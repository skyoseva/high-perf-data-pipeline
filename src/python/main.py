import asyncio
import json
import time
import threading
import websockets
import uvicorn
from pipeline import AnalyticalPipeline
import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../")))

import fast_processor
from api.main import app, DB_PATH
import logging
from logging_config import setup_logging
from telemetry import PipelineTelemetry

producer_logger = logging.getLogger("stream.producer")
writer_logger = logging.getLogger("stream.writer")

def start_fastapi(server: uvicorn.Server):
    config = server.config
    config.install_signal_handlers = False
    server.run()

async def run_stream(symbol:str, asset_id:int, queue: asyncio.Queue, batch_size:int = 50, flush_interval:float = 1.0, telemetry: PipelineTelemetry = None):

    BINANCE_WS_URL = f"wss://stream.binance.com:9443/ws/{symbol.lower()}@trade"
    processor = fast_processor.WindowStreamProcessor(window_size=500, threshold_multiplier=2.5)
    
    reconnect_delay = 2  # seconds
    max_delay = 60  # seconds
    last_trade_id = -1  # Initialize with an invalid trade ID
    raw_buffer = []
    last_flush_time = time.monotonic()

    async def flush_buffer():
        nonlocal raw_buffer, last_flush_time
        if not raw_buffer:
            return
        packets = [fast_processor.DataPacket(ts, asset_id, price) for ts, price in raw_buffer]
        t0 = time.perf_counter()
        results = processor.process_stream(packets)
        cpp_process_ms = round((time.perf_counter() - t0) * 1000, 2)
        if telemetry is not None:
            telemetry.record_cpp_batch(len(packets), cpp_process_ms)
        await queue.put((packets, results))
        if telemetry is not None:
            telemetry.set_queue_depth(queue.qsize())
        producer_logger.debug(
            "Flushed batch to queue",
            extra={
                "symbol": symbol,
                "asset_id": asset_id,
                "batch_size": len(packets),
                "cpp_process_ms": cpp_process_ms,
                "queue_depth": queue.qsize(),
            },
        )
        raw_buffer.clear()
        last_flush_time = time.monotonic()  
            
    while True:
        reconnect_delay = 2  # Reset delay on successful connection
        try:
            producer_logger.info("Connecting to Binance WebSocket stream",
                         extra={"symbol": symbol, "asset_id": asset_id})
            async with websockets.connect(BINANCE_WS_URL) as websocket:
                while True:
                    try:
                        elapsed_time = time.monotonic() - last_flush_time
                        timeout = max(0.05, flush_interval - elapsed_time)
                        message = await asyncio.wait_for(websocket.recv(), timeout=timeout)
                        data = json.loads(message)

                        trade_id = data["t"]
                        if trade_id <= last_trade_id:
                            continue  # Skip this trade as it's a duplicate or out of order
                        last_trade_id = trade_id  # Update the last processed trade ID

                        timestamp_ms = int(data["T"])
                        timestamp_sec = timestamp_ms // 1000
                        price = float(data["p"])

                        raw_buffer.append((timestamp_sec, price))

                        if len(raw_buffer) >= batch_size:
                            await flush_buffer()

                    except asyncio.TimeoutError:
                        if not raw_buffer:
                            last_flush_time = time.monotonic()  # Update last flush time even if no data was received
                        elif (time.monotonic() - last_flush_time) >= flush_interval:
                            await flush_buffer()
                        continue  # Continue to the next iteration to check for new messages or flush 
        except asyncio.CancelledError:
            if raw_buffer:
                try:
                    await flush_buffer()
                except Exception:
                    producer_logger.exception(
                        "Failed to flush buffered ticks during cancellation",
                        extra={"symbol": symbol, "asset_id": asset_id},
                    )
            raise
        except websockets.exceptions.ConnectionClosed:
            producer_logger.warning("The connection with the WebSocket was closed. Attempting to reconnect...",
                           extra={"symbol": symbol, "asset_id": asset_id})
            await asyncio.sleep(reconnect_delay)
            reconnect_delay = min(reconnect_delay * 2, max_delay)  # Exponential backoff
        except Exception:
            producer_logger.exception("An error occurred while processing the WebSocket stream",
                         extra={"symbol": symbol, "asset_id": asset_id})
            await asyncio.sleep(reconnect_delay)
            reconnect_delay = min(reconnect_delay * 2, max_delay)  # Exponential backoff


def _commit_batch_locked(pipeline: AnalyticalPipeline, db_lock: threading.Lock, packets, results,) -> float:
    with db_lock:
        t0 = time.perf_counter()
        pipeline.process_and_store(packets, results)
        return round((time.perf_counter() - t0) * 1000, 3)
    
async def pipeline_writer(queue: asyncio.Queue, db_path: str, telemetry: PipelineTelemetry, db_lock:threading.Lock, db_ready: threading.Event):

    with db_lock:
        pipeline = AnalyticalPipeline(db_path)
        pipeline.register_asset(1, "BTCUSDT", "CRYPTO")
        pipeline.register_asset(2, "ETHUSDT", "CRYPTO")
        pipeline.register_asset(3, "SOLUSDT", "CRYPTO")
        pipeline.register_asset(4, "BNBUSDT", "CRYPTO")
        pipeline.register_asset(5, "XRPUSDT", "CRYPTO")
    db_ready.set()

    try:
        while True:
            batch_size_for_log = 0
            db_commit_ms = 0.0
            try:
                packets, results = await queue.get()
                if telemetry is not None:
                    telemetry.set_queue_depth(queue.qsize())
                batch_size_for_log = len(packets)
                db_commit_ms = await asyncio.to_thread(
                    _commit_batch_locked, pipeline, db_lock, packets, results
                )
                if telemetry is not None:
                    telemetry.record_db_commit(db_commit_ms)
                writer_logger.info(
                    "Committed batch to DuckDB",
                    extra={"batch_size": batch_size_for_log, "queue_depth": queue.qsize(), "db_commit_ms": db_commit_ms},
                )
            except Exception as db_err:
                if telemetry is not None:
                    telemetry.record_db_error()
                writer_logger.exception(
                    "Failed to commit batch to DuckDB",
                    extra={"batch_size": batch_size_for_log, "queue_depth": queue.qsize(), "db_commit_ms": db_commit_ms},
                )
            finally:
                queue.task_done()
    finally:
        writer_logger.info("Pipeline writer task cancelled. Draining remaining queue items...")
        while not queue.empty():
            try:
                batch_size_for_log = 0
                db_commit_ms = 0.0
                packets, results = queue.get_nowait()
                if telemetry is not None:
                    telemetry.set_queue_depth(queue.qsize())
                batch_size_for_log = len(packets)
                db_commit_ms = await asyncio.to_thread(
                    _commit_batch_locked, pipeline, db_lock, packets, results
                )
                writer_logger.info(
                    "Committed batch to DuckDB during shutdown drain",
                    extra={"batch_size": batch_size_for_log, "queue_depth": queue.qsize(), "db_commit_ms": db_commit_ms}
                )
            except asyncio.QueueEmpty:
                break
            except Exception as e:
                if telemetry is not None:
                    telemetry.record_db_error()
                writer_logger.exception("Database error during shutdown drain",
                                 extra={"batch_size": batch_size_for_log, "queue_depth": queue.qsize(), "db_commit_ms": db_commit_ms})
            finally:
                queue.task_done()
        writer_logger.info("Pipeline writer task cancelled. Closing the database connection.")
        await asyncio.to_thread(_close_pipeline_locked, pipeline, db_lock)

def _close_pipeline_locked(pipeline: AnalyticalPipeline, db_lock: threading.Lock) -> None:
    with db_lock:
        pipeline.close()

async def main():
    db_path = "stream_analytics.duckdb"
    queue = asyncio.Queue()
    telemetry = PipelineTelemetry()
    db_lock = threading.Lock()
    db_ready = threading.Event()

    app.state.telemetry = telemetry  # Attach telemetry to FastAPI app state for access in endpoints
    app.state.db_lock = db_lock  # Attach db_lock to FastAPI app state for access in endpoints
    app.state.db_ready = db_ready  # Attach db_ready to FastAPI app state for access in endpoints

    uvi_config = uvicorn.Config(app, host="127.0.0.1", port=8000, log_level="warning")
    server = uvicorn.Server(uvi_config)

    api_thread = threading.Thread(target=start_fastapi, args=(server,), daemon=True)
    api_thread.start()
    writer_logger.info("🚀 FastAPI server started at http://127.0.0.1:8000 (Docs: /docs)")

    writer_task = asyncio.create_task(pipeline_writer(queue, db_path, telemetry, db_lock, db_ready))

    stream_tasks = [
        asyncio.create_task(
            run_stream(sym, idx, queue, batch_size=250, flush_interval=1.0, telemetry=telemetry)
        )
        for idx, sym in enumerate(["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"], start=1)
    ] 

    try:
        await asyncio.gather(*stream_tasks)
    finally:
        for task in stream_tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*stream_tasks, return_exceptions=True)

        writer_task.cancel()
        await asyncio.gather(writer_task, return_exceptions=True)

        server.should_exit = True
        await asyncio.to_thread(api_thread.join, 5.0)

if __name__ == "__main__":
    setup_logging()
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        writer_logger.info("Shutting down gracefully...")

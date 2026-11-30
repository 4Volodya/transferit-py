"""
WebSocket upload pipeline.

Fan-out matches MEGA's ``WsPoolMgr`` / ``WsUploadMgr`` behaviour from
``bdl4.js``: one pool per file (picked by size from ``usc``), up to
``DEFAULT_CONCURRENCY`` concurrent WS connections per pool, shared
chunk queue, ``bufferedAmount < 1.5 MB`` back-pressure gate.
"""

from __future__ import annotations

import asyncio
import enum
import logging
import os
import struct
import time
from fnmatch import fnmatch
from pathlib import Path
from typing import TYPE_CHECKING, Awaitable, Callable, Iterable

import websockets

from ._api import MegaAPIError
from ._crypto import (
    CHUNKMAP,
    ONE_MB,
    crc32b,
    encrypt_chunk_and_mac,
)

if TYPE_CHECKING:
    from ._api import MegaAPI

log = logging.getLogger(__name__)

# Matches ulmanager.ulDefConcurrency in bdl4.js — WS fan-out per pool.
DEFAULT_CONCURRENCY: int = 8

# Matches the ws.bufferedAmount < 1_500_000 gate in bdl4.js sendchunk().
WS_BUFFER_LIMIT: int = 1_500_000

# Per-chunk ack deadline — matches the 10 s timeout in enforcetimeouts().
ACK_TIMEOUT: float = 10.0

# Delay before re-opening a WS that dropped — bdl4.js schedules reconnectat
# = now + 5 s.
RECONNECT_DELAY: float = 5.0

# A WS whose write buffer never drains blocks ws.send() forever (bdl4.js
# never awaits a send: it skips sockets with bufferedAmount above the
# adaptive limit and opens fresh ones).  Bound it so a dead socket cannot
# freeze a worker and hide the ack deadline in the same task.
SEND_TIMEOUT: float = 30.0

# Last-resort watchdog: if nothing is acked for this long while chunks are
# still unconfirmed, re-queue everything missing.  A chunk must never be
# able to vanish from both the work queue and every in-flight set.
STALL_TIMEOUT: float = 60.0

# Reconnect messages are throttled so a shedding server cannot flood the
# console: at most one line per 10 s, plus a count of suppressed lines.
_reconnect_log = {"last": 0.0, "suppressed": 0}


def _log_reconnect(worker_id: int, reason: str) -> None:
    now = time.monotonic()
    if now - _reconnect_log["last"] >= 10.0:
        extra = ""
        if _reconnect_log["suppressed"]:
            extra = f" (+{_reconnect_log['suppressed']} more)"
            _reconnect_log["suppressed"] = 0
        _reconnect_log["last"] = now
        log.warning(
            "ws worker %d: %s - reconnecting in %.0fs%s",
            worker_id,
            reason,
            RECONNECT_DELAY,
            extra,
        )
    else:
        _reconnect_log["suppressed"] += 1


class _MsgType(enum.IntEnum):
    CHUNK_ACK = 1
    CHUNK_ALREADY = 2
    CRC_FAIL = 3
    COMPLETE = 4
    SHED = 5
    BACKOFF = 6
    CHUNK_ACK_ALT = 7


# ---------- chunking ----------


def iter_chunks(size: int) -> tuple[list[tuple[int, int]], bool]:
    """Compute MEGA chunkmap offsets/lengths and whether an empty tail frame is needed."""
    chunks: list[tuple[int, int]] = []
    pos = 0
    truncated_last = False
    while pos < size:
        nominal = CHUNKMAP.get(pos, ONE_MB)
        remaining = size - pos
        if remaining < nominal:
            chunks.append((pos, remaining))
            pos += remaining
            truncated_last = True
        else:
            chunks.append((pos, nominal))
            pos += nominal
            truncated_last = False
    need_empty_tail = (size == 0) or (not truncated_last)
    return chunks, need_empty_tail


# ---------- single-file WebSocket upload ----------


class _WsDisconnect(Exception):
    """Internal signal: this worker's WS needs to reconnect (with chunk replay)."""


class _UploadRestart(Exception):
    """Internal signal: the server rejected the upload; restart it from scratch."""


async def _ws_upload_one(
    ws_host: str,
    ws_uri: str,
    path: Path,
    ul_key: list[int],
    *,
    fileno: int = 1,
    concurrency: int = DEFAULT_CONCURRENCY,
    size: int | None = None,
    progress=None,
    refresh_pool: Callable[[], Awaitable[tuple[str, str]]] | None = None,
) -> tuple[bytes, list[list[int]]]:
    """
    Upload a single file across up to ``concurrency`` WebSockets.  Returns
    ``(completion_token, chunk_macs_ordered_by_offset)``.

    ``fileno`` must be unique per file within a MEGA session — the server
    tracks upload state by ``(session, fileno)``, not per WS connection.

    Matches bdl4.js ``WsUploadMgr`` semantics: per-chunk 10 s ack deadline,
    on WS close the in-flight chunks are prepended back to the queue
    (``toresend``), and the socket re-opens after a 5 s delay.
    """
    url_holder = [f"wss://{ws_host}/{ws_uri}"]
    if size is None:
        size = path.stat().st_size

    chunk_offsets, need_empty_tail = iter_chunks(size)
    work_queue: list[tuple[int, int]] = list(chunk_offsets)
    if need_empty_tail:
        work_queue.append((size, 0))
    total_chunks = len(work_queue)

    # Retrigger frame: the empty size-confirmation frame at offset ==
    # size.  Matches the official client (bdl4.js "Missing upload
    # confirmation ... retriggering" -> [file.size, 0, fileno]).  If the
    # connection carrying the final frame drops before the type-4 token
    # arrives, resending this frame prompts the server to send it again.
    final_frame: tuple[int, int] | None = (size, 0)
    last_final_resend = [0.0]
    final_resend_count = [0]
    # Loop time of the type-7 ("final chunk ingested") message.  bdl4.js
    # only retriggers the size-confirmation frame after this arrives
    # ("havelastchunkconfirmation"); sending it earlier is answered with
    # ERANGE (-7), which used to abort and restart the whole upload.
    final_ack_at = [0.0]

    # Type-5 "distress" does not close the connection in bdl4.js: it only
    # asks for a fresh pool list so *future* reconnects land elsewhere.
    # One shared task keeps eight workers from firing eight usc calls.
    pool_refresh_task: list[asyncio.Task | None] = [None]

    async def _refresh_pool_after_shed() -> None:
        if refresh_pool is None:
            return
        try:
            await refresh_pool()
        except Exception as ex:  # noqa: BLE001 - pool refresh is best effort
            log.warning("pool refresh after distress failed: %s", ex)
            return
        # Only *new* uploads pick up the refreshed list.  bdl4.js keeps an
        # in-progress file on its original pool until it completes (the old
        # pool object survives the refresh); moving a half-uploaded file to
        # a different storage node splits it and the server never reports
        # the final chunk (type 7), so the upload can never complete.
        log.info("server in distress - pool list refreshed for future uploads")

    q_lock = asyncio.Lock()
    file_lock = asyncio.Lock()
    macs_by_offset: dict[int, list[int]] = {}
    # Keyed by pos; popped on first ack, so duplicate acks become no-ops.
    unacked_lengths: dict[int, int] = dict(chunk_offsets)
    if need_empty_tail:
        unacked_lengths[size] = 0
    completion_token: list[bytes | None] = [None]
    done = asyncio.Event()
    bytes_acked = [0]
    progress_lock = asyncio.Lock()
    last_ack_at = [asyncio.get_running_loop().time()]
    stall_recovery_at = [0.0]
    # Loop time when the last unconfirmed chunk was acked.  If type-7 never
    # follows, the server has lost the file state (bdl4.js finalise() calls
    # that "server has lost the plot" and restarts with -8).
    all_acked_at = [0.0]

    fh = path.open("rb")

    async def _take_chunk() -> tuple[int, int] | None:
        async with q_lock:
            if work_queue:
                return work_queue.pop(0)
        return None

    async def _prepend(chunks: list[tuple[int, int]]) -> None:
        if not chunks:
            return
        async with q_lock:
            work_queue[:0] = chunks

    async def _read_and_encrypt(pos: int, length: int) -> bytes:
        async with file_lock:
            fh.seek(pos)
            data = fh.read(length)
        ct, mac = encrypt_chunk_and_mac(data, ul_key, pos)
        macs_by_offset[pos] = mac
        return ct

    async def _record_ack(pos: int) -> None:
        length = unacked_lengths.pop(pos, None)
        if length is None:
            return
        last_ack_at[0] = asyncio.get_running_loop().time()
        if not unacked_lengths:
            all_acked_at[0] = last_ack_at[0]
        async with progress_lock:
            bytes_acked[0] += length
            if progress:
                progress(min(bytes_acked[0], size), size)

    async def worker(worker_id: int) -> None:
        # pos -> (length, ack_deadline). Both pieces move together, so one
        # dict keeps them in sync and iteration hits cache.
        in_flight: dict[int, tuple[int, float]] = {}
        loop = asyncio.get_running_loop()
        backoff_until = [0.0]


        async def _drop_in_flight() -> None:
            if in_flight:
                await _prepend([(p, length) for p, (length, _) in in_flight.items()])
                in_flight.clear()

        async def _recv_loop(ws) -> None:
            async for msg in ws:
                if not isinstance(msg, (bytes, bytearray)):
                    continue
                mview = bytes(msg)
                if len(mview) < 9:
                    continue
                body = mview[:-4]
                mcrc = struct.unpack_from("<I", mview, len(mview) - 4)[0]
                if crc32b(body) != mcrc:
                    raise MegaAPIError("ws CRC mismatch on server msg")
                mtype = struct.unpack_from("<b", body, 12)[0]
                mpos = struct.unpack_from("<Q", body, 4)[0]
                if mtype < 0:
                    raise _UploadRestart(
                        f"server signalled upload error type={mtype} at pos={mpos}"
                    )
                if mtype not in (
                    _MsgType.CHUNK_ACK,
                    _MsgType.BACKOFF,
                    _MsgType.SHED,
                ):
                    log.info("ws msg type=%s pos=%s", mtype, mpos)
                if mtype in (
                    _MsgType.CHUNK_ACK,
                    _MsgType.CHUNK_ACK_ALT,
                    _MsgType.CHUNK_ALREADY,
                ):
                    in_flight.pop(mpos, None)
                    await _record_ack(mpos)
                    if mtype == _MsgType.CHUNK_ACK_ALT:
                        # Final chunk ingested: completion (type 4) is now
                        # owed on this connection or recoverable via the
                        # size-confirmation retrigger.
                        final_ack_at[0] = loop.time()
                elif mtype == _MsgType.CRC_FAIL:
                    raise MegaAPIError(
                        f"server reports chunk CRC fail at offset {mpos}"
                    )
                elif mtype == _MsgType.COMPLETE:
                    tlen = body[13]
                    completion_token[0] = bytes(body[14 : 14 + tlen])
                    done.set()
                    return
                elif mtype == _MsgType.BACKOFF:
                    # Server asks for a pause before more data is sent.
                    # Record a deadline; the send loop honors it without
                    # blocking this receive loop (acks must keep flowing).
                    pause = min(mpos / 1000.0, 30.0)
                    backoff_until[0] = max(backoff_until[0], loop.time() + pause)
                    # A server-requested pause is not a stalled connection:
                    # push the ack deadlines out by the same amount.
                    for p, (length, dl) in list(in_flight.items()):
                        in_flight[p] = (length, dl + pause)
                    log.debug("server requested backoff %sms", mpos)
                elif mtype == _MsgType.SHED:
                    # "Server in distress - refresh pool target URLs" (bdl4.js).
                    # The connection keeps working: do NOT drop it.  Closing
                    # here replayed in-flight chunks, the server shed the
                    # replacement too, and the resulting storm starved the
                    # tail chunks and lost the one-shot type-7/type-4
                    # completion.  Only future reconnects use the new pool.
                    task = pool_refresh_task[0]
                    if task is None or task.done():
                        pool_refresh_task[0] = asyncio.create_task(
                            _refresh_pool_after_shed()
                        )
                    log.debug("server distress (type 5) at pos=%s", mpos)

        while not done.is_set():
            try:
                async with websockets.connect(
                    url_holder[0], max_size=None, ping_interval=20, ping_timeout=60
                ) as ws:

                    recv_task = asyncio.create_task(_recv_loop(ws))
                    try:
                        while not done.is_set():
                            # bdl4.js enforcetimeouts() runs every ~10 s —
                            # only scan in_flight when there's something in it.
                            if in_flight:
                                now = loop.time()
                                for pos, (_, dl) in list(in_flight.items()):
                                    if now > dl:
                                        raise _WsDisconnect(f"ack timeout pos={pos}")

                            if recv_task.done():
                                recv_task.result()
                                if not done.is_set():
                                    raise _WsDisconnect("recv loop ended")

                            chunk = await _take_chunk()
                            if chunk is None:
                                # Last-resort watchdog.  A chunk that is in
                                # neither the work queue nor any in-flight
                                # set can never be acked; recover by
                                # re-queueing everything still unconfirmed.
                                now = loop.time()
                                if (
                                    unacked_lengths
                                    and now - last_ack_at[0] > STALL_TIMEOUT
                                    and now - stall_recovery_at[0] > STALL_TIMEOUT
                                ):
                                    stall_recovery_at[0] = now
                                    missing = sorted(unacked_lengths.items())
                                    log.warning(
                                        "no acks for %.0fs - re-queueing %d "
                                        "chunk(s) to recover",
                                        STALL_TIMEOUT,
                                        len(missing),
                                    )
                                    await _prepend(missing)
                                    continue
                                # Every chunk is acked but type-7 never came:
                                # the server lost the file state (bdl4.js
                                # finalise() calls this "server has lost the
                                # plot" and restarts with -8).  A retrigger is
                                # only valid after type-7, so restart.
                                if (
                                    not done.is_set()
                                    and not unacked_lengths
                                    and final_ack_at[0] == 0.0
                                    and all_acked_at[0] > 0.0
                                    and loop.time() - all_acked_at[0] > 10.0
                                ):
                                    raise _UploadRestart(
                                        "all chunks acked but no final-chunk "
                                        "confirmation (type 7)"
                                    )
                                # Nothing queued.  If every chunk is acked
                                # but the completion token never arrived,
                                # the connection that carried the final
                                # frame likely dropped before type-4.
                                # Resend the size-confirmation frame
                                # (idempotent) to prompt the server to
                                # send the token again.
                                if (
                                    not done.is_set()
                                    and final_frame is not None
                                    and not unacked_lengths
                                    and final_ack_at[0] > 0.0
                                    and loop.time() - final_ack_at[0] >= 3.0
                                    and loop.time() - last_final_resend[0] >= 3.0
                                ):
                                    last_final_resend[0] = loop.time()
                                    # bdl4.js resets havelastchunkconfirmation
                                    # here, so the next retry is 3 s later.
                                    final_ack_at[0] = loop.time()
                                    final_resend_count[0] += 1
                                    if final_resend_count[0] > 20:
                                        raise _UploadRestart(
                                            "no completion token after "
                                            "20 retriggers"
                                        )
                                    log.info(
                                        "missing upload confirmation - "
                                        "retriggering size-confirmation frame"
                                    )
                                    chunk = final_frame
                                else:
                                    await asyncio.sleep(0.1)
                                    continue

                            pos, length = chunk

                            if backoff_until[0] > loop.time():
                                await asyncio.sleep(backoff_until[0] - loop.time())

                            send_deadline = loop.time() + ACK_TIMEOUT
                            while not done.is_set():
                                transport = getattr(ws, "transport", None)
                                buffered = (
                                    getattr(transport, "_buffer_size", 0)
                                    if transport
                                    else 0
                                )
                                if buffered < WS_BUFFER_LIMIT:
                                    break
                                # A half-dead socket can leave the buffer
                                # permanently full; never spin here forever.
                                if recv_task.done():
                                    recv_task.result()
                                    raise _WsDisconnect(
                                        "connection closed while sending"
                                    )
                                if loop.time() > send_deadline:
                                    raise _WsDisconnect("send buffer stalled")
                                await asyncio.sleep(0.01)

                            if done.is_set():
                                # Another worker raced us to completion.
                                await _prepend([chunk])
                                break

                            ct = await _read_and_encrypt(pos, length)
                            header = bytearray(20)
                            struct.pack_into("<I", header, 0, fileno)
                            struct.pack_into("<Q", header, 4, pos)
                            struct.pack_into("<I", header, 12, length)
                            struct.pack_into(
                                "<I",
                                header,
                                16,
                                crc32b(ct, crc32b(bytes(header[:16]))),
                            )
                            in_flight[pos] = (length, loop.time() + ACK_TIMEOUT)
                            try:
                                await asyncio.wait_for(
                                    ws.send(bytes(header)), SEND_TIMEOUT
                                )
                                if ct:
                                    await asyncio.wait_for(
                                        ws.send(ct), SEND_TIMEOUT
                                    )
                            except TimeoutError:
                                # ws.send() blocked: the peer stopped reading.
                                # Leave the chunk in in_flight so the handler
                                # below re-queues it for replay.
                                raise _WsDisconnect(
                                    f"send stalled {SEND_TIMEOUT:.0f}s at pos={pos}"
                                ) from None
                            except (
                                websockets.ConnectionClosed,
                                OSError,
                                asyncio.CancelledError,
                            ):
                                # Never drop the chunk here: it is replayed by
                                # _drop_in_flight().  Popping it (an earlier
                                # "ghost entry" fix) lost the chunk for good -
                                # the upload then hung silently at ~898 MiB
                                # with nothing in flight and nothing queued.
                                raise
                    finally:
                        if not recv_task.done():
                            recv_task.cancel()
                        try:
                            await recv_task
                        except (asyncio.CancelledError, Exception):
                            pass
            except asyncio.CancelledError:
                await _drop_in_flight()
                raise
            except (_WsDisconnect, websockets.ConnectionClosed, OSError) as ex:
                await _drop_in_flight()
                if done.is_set():
                    return
                _log_reconnect(worker_id, str(ex))
                await asyncio.sleep(RECONNECT_DELAY)
            except Exception:
                await _drop_in_flight()
                done.set()
                raise

    n = max(1, min(concurrency, total_chunks))
    workers = [asyncio.create_task(worker(i)) for i in range(n)]
    done_task = asyncio.create_task(done.wait())
    try:
        await asyncio.wait([done_task, *workers], return_when=asyncio.FIRST_COMPLETED)
        # Workers only finish on cancellation or hard error; surface it.
        for w in workers:
            if w.done() and not w.cancelled():
                w.result()
    finally:
        done_task.cancel()
        for w in workers:
            if not w.done():
                w.cancel()
        await asyncio.gather(done_task, *workers, return_exceptions=True)
        task = pool_refresh_task[0]
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        fh.close()

    if completion_token[0] is None:
        raise MegaAPIError("upload ended without completion token")

    ordered_macs = [macs_by_offset[o] for o in sorted(macs_by_offset)]
    return completion_token[0], ordered_macs


# ---------- folder walker ----------


def walk_folder(
    root: Path,
    *,
    exclude: Iterable[str] | None = None,
) -> tuple[list[Path], list[str]]:
    """
    Walk a folder (non-symlink-following), return:
        files          — regular files, deterministic order
        dir_rel_paths  — sub-directories as POSIX-style relative paths,
                          parent-before-child, ready to feed to mkdir

    ``exclude`` is a sequence of :mod:`fnmatch` glob patterns.  Each directory
    basename, file basename, and full POSIX-relative path is tested against
    every pattern — any match skips the entry (directories are pruned, so
    their contents aren't walked at all).

    Empty folders are preserved.  Hidden / dotfiles are included unless
    matched by an ``exclude`` pattern.
    """
    if not root.is_dir():
        raise NotADirectoryError(root)

    patterns = list(exclude or ())

    def matches(name: str, rel: str) -> bool:
        return any(fnmatch(name, pat) or fnmatch(rel, pat) for pat in patterns)

    files: list[Path] = []
    dir_set: set[str] = set()

    for dirpath, dirnames, filenames in os.walk(root):
        dirnames.sort()
        filenames.sort()
        base = Path(dirpath)
        rel = base.relative_to(root)
        rel_posix = "" if str(rel) == "." else rel.as_posix()

        if patterns:
            # Prune in-place so os.walk never descends into excluded trees.
            dirnames[:] = [
                d
                for d in dirnames
                if not matches(d, f"{rel_posix}/{d}" if rel_posix else d)
            ]

        if rel_posix:
            dir_set.add(rel_posix)

        for fn in filenames:
            f_rel = f"{rel_posix}/{fn}" if rel_posix else fn
            if patterns and matches(fn, f_rel):
                continue
            files.append(base / fn)

    dir_rel_paths = sorted(dir_set, key=lambda s: (s.count("/"), s))
    return files, dir_rel_paths


def build_remote_tree(
    api: MegaAPI, root_handle: str, dir_rel_paths: list[str]
) -> dict[str, str]:
    """Materialise a remote folder tree; return ``rel_posix_path → handle``."""
    handles: dict[str, str] = {"": root_handle}
    for rel in dir_rel_paths:  # parents precede children
        parent_rel, _, name = rel.rpartition("/")
        parent_h = handles.get(parent_rel, root_handle)
        handles[rel] = api.create_subfolder(parent_h, name)
    return handles

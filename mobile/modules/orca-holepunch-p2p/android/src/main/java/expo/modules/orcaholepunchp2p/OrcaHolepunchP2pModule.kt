package expo.modules.orcaholepunchp2p

import android.content.Context
import android.util.Base64
import expo.modules.kotlin.modules.Module
import expo.modules.kotlin.modules.ModuleDefinition
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import to.holepunch.bare.kit.Ipc
import to.holepunch.bare.kit.Worklet
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.charset.StandardCharsets

/**
 * Runs a singleton Holepunch Bare worklet (`orca-p2p-worklet.bundle`) that manages HyperDHT
 * client connections multiplexed by connId over a 9-byte binary IPC framing protocol.
 */
class OrcaHolepunchP2pModule : Module() {
  private val lock = Any()
  private var scope: CoroutineScope? = null
  private var worklet: Worklet? = null
  private var ipc: Ipc? = null
  private var writeQueue: Channel<ByteArray>? = null

  override fun definition() = ModuleDefinition {
    Name("OrcaHolepunchP2p")

    Events("onP2pEvent")

    Function("isAvailable") {
      hasBundledWorklet()
    }

    Function("dial") { connId: Int, peerPublicKeyB64: String ->
      val keyBytes = Base64.decode(peerPublicKeyB64, Base64.DEFAULT)
      if (keyBytes.size != 32) {
        throw IllegalArgumentException("Expected 32-byte HyperDHT peer public key")
      }
      sendIpcFrame(OP_DIAL, connId, keyBytes)
    }

    Function("sendText") { connId: Int, text: String ->
      sendIpcFrame(OP_SEND_TEXT, connId, text.toByteArray(StandardCharsets.UTF_8))
    }

    Function("sendBinaryBase64") { connId: Int, base64: String ->
      sendIpcFrame(OP_SEND_BINARY, connId, Base64.decode(base64, Base64.DEFAULT))
    }

    Function("close") { connId: Int, code: Int, reason: String ->
      val reasonBytes = reason.toByteArray(StandardCharsets.UTF_8)
      val payload = ByteBuffer.allocate(2 + reasonBytes.size).order(ByteOrder.BIG_ENDIAN)
      payload.putShort((code and 0xffff).toShort())
      payload.put(reasonBytes)
      sendIpcFrame(OP_CLOSE, connId, payload.array())
    }

    Function("destroy") { connId: Int ->
      sendIpcFrame(OP_DESTROY, connId, ByteArray(0))
    }

    Function("networkChanged") {
      synchronized(lock) {
        if (ipc != null) {
          sendIpcFrameLocked(OP_NETWORK_CHANGED, 0, ByteArray(0))
        }
      }
    }

    OnDestroy {
      stopWorklet()
    }
  }

  private fun hasBundledWorklet(): Boolean {
    val context = appContext.reactContext ?: return false
    return try {
      context.assets.open(BUNDLE_ASSET_NAME).use { true }
    } catch (_: Throwable) {
      false
    }
  }

  private fun ensureStartedLocked(context: Context): Ipc {
    ipc?.let { return it }
    val app = context.applicationContext
    val bundle = app.assets.open(BUNDLE_ASSET_NAME).use { it.readBytes() }
    val kit = Worklet(app)
    val channel = Ipc(kit)
    kit.start("/$BUNDLE_ASSET_NAME", bundle, listOf(app.filesDir.path))
    val newScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    val queue = Channel<ByteArray>(Channel.UNLIMITED)
    worklet = kit
    ipc = channel
    scope = newScope
    writeQueue = queue
    newScope.launch {
      try {
        for (frame in queue) {
          channel.write(frame)
        }
      } catch (_: Throwable) {
        // Worklet stopped.
      }
    }
    newScope.launch {
      readIpcLoop(channel)
    }
    return channel
  }

  private fun sendIpcFrame(op: Byte, connId: Int, payload: ByteArray) {
    val context = appContext.reactContext ?: throw IllegalStateException("React context unavailable")
    synchronized(lock) {
      ensureStartedLocked(context)
      sendIpcFrameLocked(op, connId, payload)
    }
  }

  private fun sendIpcFrameLocked(op: Byte, connId: Int, payload: ByteArray) {
    val queue = writeQueue ?: return
    val frame = ByteBuffer.allocate(IPC_HEADER_BYTES + payload.size).order(ByteOrder.BIG_ENDIAN)
    frame.put(op)
    frame.putInt(connId)
    frame.putInt(payload.size)
    frame.put(payload)
    queue.trySend(frame.array())
  }

  private suspend fun readIpcLoop(channel: Ipc) {
    val buffer = ByteArrayOutputStream()
    try {
      channel.data.collect { chunk ->
        buffer.write(chunk)
        var bytes = buffer.toByteArray()
        var offset = 0
        while (bytes.size - offset >= IPC_HEADER_BYTES) {
          val view = ByteBuffer.wrap(bytes, offset, IPC_HEADER_BYTES).order(ByteOrder.BIG_ENDIAN)
          val op = view.get()
          val connId = view.getInt()
          val payloadLen = view.getInt()
          if (payloadLen < 0 || payloadLen > MAX_IPC_PAYLOAD_BYTES) {
            offset = bytes.size
            break
          }
          if (bytes.size - offset < IPC_HEADER_BYTES + payloadLen) {
            break
          }
          val payloadStart = offset + IPC_HEADER_BYTES
          val payload = bytes.copyOfRange(payloadStart, payloadStart + payloadLen)
          offset = payloadStart + payloadLen
          dispatchEvent(op, connId, payload)
        }
        if (offset > 0) {
          val remaining = bytes.copyOfRange(offset, bytes.size)
          buffer.reset()
          if (remaining.isNotEmpty()) {
            buffer.write(remaining)
          }
        }
      }
    } catch (_: Throwable) {
      // Worklet stopped.
    }
  }

  private fun dispatchEvent(op: Byte, connId: Int, payload: ByteArray) {
    val event: Map<String, Any?> = when (op) {
      EVT_OPEN -> mapOf("type" to "open", "connId" to connId)
      EVT_TEXT -> mapOf(
        "type" to "text",
        "connId" to connId,
        "data" to String(payload, StandardCharsets.UTF_8)
      )
      EVT_BINARY -> mapOf(
        "type" to "binary",
        "connId" to connId,
        "data" to Base64.encodeToString(payload, Base64.NO_WRAP)
      )
      EVT_CLOSE -> {
        val code = if (payload.size >= 2) {
          ByteBuffer.wrap(payload, 0, 2).order(ByteOrder.BIG_ENDIAN).short.toInt() and 0xffff
        } else {
          1006
        }
        val reason = if (payload.size > 2) {
          String(payload, 2, payload.size - 2, StandardCharsets.UTF_8)
        } else {
          ""
        }
        mapOf("type" to "close", "connId" to connId, "code" to code, "reason" to reason)
      }
      EVT_ERROR -> mapOf(
        "type" to "error",
        "connId" to connId,
        "reason" to String(payload, StandardCharsets.UTF_8)
      )
      else -> return
    }
    sendEvent("onP2pEvent", event)
  }

  private fun stopWorklet() {
    synchronized(lock) {
      writeQueue?.close()
      writeQueue = null
      runCatching { worklet?.terminate() }
      runCatching { ipc?.close() }
      scope?.cancel()
      worklet = null
      ipc = null
      scope = null
    }
  }

  private companion object {
    const val BUNDLE_ASSET_NAME = "orca-p2p-worklet.bundle"
    const val IPC_HEADER_BYTES = 9
    const val MAX_IPC_PAYLOAD_BYTES = 16 * 1024 * 1024

    const val OP_DIAL: Byte = 0x01
    const val OP_SEND_TEXT: Byte = 0x02
    const val OP_SEND_BINARY: Byte = 0x03
    const val OP_CLOSE: Byte = 0x04
    const val OP_DESTROY: Byte = 0x05
    const val OP_NETWORK_CHANGED: Byte = 0x06

    const val EVT_OPEN: Byte = 0x11
    const val EVT_TEXT: Byte = 0x12
    const val EVT_BINARY: Byte = 0x13
    const val EVT_CLOSE: Byte = 0x14
    const val EVT_ERROR: Byte = 0x15
  }
}

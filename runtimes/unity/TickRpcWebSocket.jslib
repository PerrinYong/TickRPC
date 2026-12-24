var TickRpcWsLib = {
  $TickRpcWsState: {
    socket: null,
    kind: "",
    ready: false
  },

  TickRpcWsConnect__deps: ["$TickRpcWsState"],
  TickRpcWsConnect: function (urlPtr, gameObjectPtr, onOpenPtr, onMessagePtr, onClosePtr) {
    var decodeStr = function (ptr) {
      if (typeof UTF8ToString === "function") {
        return UTF8ToString(ptr);
      }
      return Pointer_stringify(ptr);
    };

    var url = decodeStr(urlPtr);
    var goName = decodeStr(gameObjectPtr);
    var onOpen = decodeStr(onOpenPtr);
    var onMessage = decodeStr(onMessagePtr);
    var onClose = decodeStr(onClosePtr);

    var state = TickRpcWsState;
    if (state.socket) {
      var previous = state.socket;
      state.socket = null;
      state.ready = false;
      state.kind = "";
      try {
        previous.close();
      } catch (_err) {
        // Ignore teardown errors.
      }
    }

    var emit = function (methodName, payload) {
      if (typeof SendMessage === "function") {
        SendMessage(goName, methodName, payload || "");
      }
    };

    var root = typeof globalThis !== "undefined" ? globalThis : window;
    if (root && root.wx && typeof root.wx.connectSocket === "function") {
      state.kind = "wx";
      var wxTask = root.wx.connectSocket({ url: url });
      state.socket = wxTask;
      wxTask.onOpen(function () {
        if (state.socket !== wxTask) return;
        state.ready = true;
        emit(onOpen, "");
      });
      wxTask.onMessage(function (res) {
        if (state.socket !== wxTask) return;
        emit(onMessage, typeof res.data === "string" ? res.data : "");
      });
      wxTask.onClose(function () {
        if (state.socket !== wxTask) return;
        state.socket = null;
        state.ready = false;
        emit(onClose, "");
      });
      wxTask.onError(function () {
        if (state.socket !== wxTask) return;
        state.socket = null;
        state.ready = false;
        emit(onClose, "error");
      });
      return;
    }

    if (root && root.tt && typeof root.tt.connectSocket === "function") {
      state.kind = "tt";
      var ttTask = root.tt.connectSocket({ url: url });
      state.socket = ttTask;
      ttTask.onOpen(function () {
        if (state.socket !== ttTask) return;
        state.ready = true;
        emit(onOpen, "");
      });
      ttTask.onMessage(function (res) {
        if (state.socket !== ttTask) return;
        emit(onMessage, typeof res.data === "string" ? res.data : "");
      });
      ttTask.onClose(function () {
        if (state.socket !== ttTask) return;
        state.socket = null;
        state.ready = false;
        emit(onClose, "");
      });
      ttTask.onError(function () {
        if (state.socket !== ttTask) return;
        state.socket = null;
        state.ready = false;
        emit(onClose, "error");
      });
      return;
    }

    if (typeof WebSocket === "function") {
      state.kind = "ws";
      var ws = new WebSocket(url);
      state.socket = ws;
      ws.onopen = function () {
        if (state.socket !== ws) return;
        state.ready = true;
        emit(onOpen, "");
      };
      ws.onmessage = function (evt) {
        if (state.socket !== ws) return;
        emit(onMessage, typeof evt.data === "string" ? evt.data : "");
      };
      ws.onclose = function () {
        if (state.socket !== ws) return;
        state.socket = null;
        state.ready = false;
        emit(onClose, "");
      };
      ws.onerror = function () {
        if (state.socket !== ws) return;
        state.socket = null;
        state.ready = false;
        emit(onClose, "error");
      };
    }
  },

  TickRpcWsSend__deps: ["$TickRpcWsState"],
  TickRpcWsSend: function (textPtr) {
    var state = TickRpcWsState;
    if (!state.socket || !state.ready) {
      return;
    }
    var text = typeof UTF8ToString === "function" ? UTF8ToString(textPtr) : Pointer_stringify(textPtr);
    try {
      if (state.kind === "wx" || state.kind === "tt") {
        state.socket.send({ data: text });
      } else {
        state.socket.send(text);
      }
    } catch (_err) {
      // Ignore send failure after peer disconnect.
    }
  },

  TickRpcWsClose__deps: ["$TickRpcWsState"],
  TickRpcWsClose: function () {
    var state = TickRpcWsState;
    if (!state.socket) {
      return;
    }
    var current = state.socket;
    state.socket = null;
    state.ready = false;
    state.kind = "";
    try {
      current.close();
    } catch (_err) {
      // Ignore close errors.
    }
  },

  TickRpcWsGetState__deps: ["$TickRpcWsState"],
  TickRpcWsGetState: function () {
    return TickRpcWsState.ready ? 1 : 0;
  }
};

mergeInto(LibraryManager.library, TickRpcWsLib);

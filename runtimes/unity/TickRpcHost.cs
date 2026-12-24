using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
#if !TICKRPC_CORE_ONLY
using UnityEngine;
#endif

namespace TickRpc
{
    public sealed class ObservedEventRecord
    {
        public string Hook = string.Empty;
        public int Count = 1;
        public string Kind = string.Empty;
        public int Frames;
        public string Message = string.Empty;
        public Dictionary<string, object> Extra = new Dictionary<string, object>();

        public Dictionary<string, object> ToDictionary()
        {
            return new Dictionary<string, object>
            {
                { "hook", Hook ?? string.Empty },
                { "count", Count },
                { "kind", Kind ?? string.Empty },
                { "frames", Frames },
                { "message", Message ?? string.Empty },
                { "extra", Extra ?? new Dictionary<string, object>() }
            };
        }
    }

    public sealed class RpcContext
    {
        public string Operation { get; internal set; } = string.Empty;
        public Dictionary<string, object> Args { get; internal set; } = new Dictionary<string, object>();
        public Dictionary<string, object> Context { get; internal set; } = new Dictionary<string, object>();
        public string ExpectedInput { get; set; }
        public string Status { get; set; } = "COMPLETED";
        public Dictionary<string, object> ReturnData { get; } = new Dictionary<string, object>();
        public List<ObservedEventRecord> ObservedEvents { get; } = new List<ObservedEventRecord>();

        public void RecordObservedEvent(
            string hook,
            int count = 1,
            string kind = "",
            int frames = 0,
            string message = "",
            Dictionary<string, object> extra = null)
        {
            ObservedEvents.Add(new ObservedEventRecord
            {
                Hook = hook ?? string.Empty,
                Count = count,
                Kind = kind ?? string.Empty,
                Frames = frames,
                Message = message ?? string.Empty,
                Extra = extra ?? new Dictionary<string, object>()
            });
        }
    }

    /// <summary>Engine-neutral RPC session. Feed messages from the transport and pump Tick on the game thread.</summary>
    public abstract class TickRpcSession
    {
        protected abstract string EngineName { get; }
        protected abstract string EngineVersion { get; }
        protected abstract string PlatformName { get; }
        protected abstract void StartRoutine(IEnumerator routine);
        protected abstract object WaitForDelay(int milliseconds);
        public abstract void StopTransport();

        public const string ProtocolVersion = "tickrpc/v1";
        public const int DefaultTcpPort = 15009;
        public const int MaxFrameBytes = 4 * 1024 * 1024;

        private const int ErrParseError = -32700;
        private const int ErrInvalidRequest = -32600;
        private const int ErrMethodNotFound = -32601;
        private const int ErrInvalidParams = -32602;
        private const int ErrOperationFailed = -32000;

        private sealed class PendingRequest
        {
            public bool HasId;
            public object RequestId;
            public string Method;
            public Dictionary<string, object> Params;
            public Action<string> Reply;
        }

        private readonly Dictionary<string, Action<RpcContext>> _syncHandlers =
            new Dictionary<string, Action<RpcContext>>(StringComparer.Ordinal);
        private readonly Dictionary<string, Func<RpcContext, IEnumerator>> _coroutineHandlers =
            new Dictionary<string, Func<RpcContext, IEnumerator>>(StringComparer.Ordinal);
        private readonly ConcurrentQueue<PendingRequest> _inboundQueue = new ConcurrentQueue<PendingRequest>();

        private Func<Dictionary<string, object>, Dictionary<string, object>> _ensureReadyHandler;
        private Action<string> _diagnosticSink;
        private Dictionary<string, object> _helloMetadata = new Dictionary<string, object>();

        private string _sessionId = string.Empty;
        private bool _ready = true;
        private int _pendingCount;
        private int _activeCoroutines;
        private double _quiesceUntilMonoMs;
        private readonly Stopwatch _monoClock = Stopwatch.StartNew();

        public bool IsReady => _ready;
        public string SessionId => _sessionId;
        public bool IsQuiescing => GetMonotonicMs() < _quiesceUntilMonoMs;

        public void Configure(
            string sessionId = "",
            bool ready = true,
            Dictionary<string, object> metadata = null,
            Action<string> diagnosticSink = null)
        {
            _sessionId = sessionId ?? string.Empty;
            _ready = ready;
            _helloMetadata = metadata != null
                ? new Dictionary<string, object>(metadata)
                : new Dictionary<string, object>();
            _diagnosticSink = diagnosticSink;
        }

        public void SetReady(bool ready)
        {
            _ready = ready;
        }

        public void SetEnsureReadyHandler(Func<Dictionary<string, object>, Dictionary<string, object>> handler)
        {
            _ensureReadyHandler = handler;
        }

        public void RegisterOperation(string name, Action<RpcContext> handler)
        {
            if (string.IsNullOrEmpty(name) || handler == null)
            {
                return;
            }
            _coroutineHandlers.Remove(name);
            _syncHandlers[name] = handler;
        }

        public void RegisterCoroutine(string name, Func<RpcContext, IEnumerator> handler)
        {
            if (string.IsNullOrEmpty(name) || handler == null)
            {
                return;
            }
            _syncHandlers.Remove(name);
            _coroutineHandlers[name] = handler;
        }

        public void Tick()
        {
            if (Volatile.Read(ref _pendingCount) == 0 && _activeCoroutines == 0) return;

            while (_inboundQueue.TryDequeue(out PendingRequest req))
            {
                Interlocked.Decrement(ref _pendingCount);
                DispatchOnMainThread(req);
            }
        }

        private void DispatchOnMainThread(PendingRequest req)
        {
            if (req.Method == "rpc.hello")
            {
                SendResult(req, BuildHelloPayload());
                return;
            }

            if (req.Method == "rpc.ensure_ready")
            {
                try
                {
                    Dictionary<string, object> config = GetDictParam(req.Params, "config");
                    Dictionary<string, object> res;
                    if (_ensureReadyHandler != null)
                    {
                        Dictionary<string, object> custom = _ensureReadyHandler(config);
                        res = custom != null
                            ? new Dictionary<string, object>(custom)
                            : new Dictionary<string, object>();
                        if (res.TryGetValue("ready", out object readyObj) && readyObj is bool readyBool)
                        {
                            _ready = readyBool;
                        }
                        else if (!res.ContainsKey("ready") || res["ready"] == null)
                        {
                            _ready = true;
                            res["ready"] = true;
                        }
                        else
                        {
                            _ready = Convert.ToBoolean(res["ready"], CultureInfo.InvariantCulture);
                            res["ready"] = _ready;
                        }
                    }
                    else
                    {
                        res = new Dictionary<string, object>
                        {
                            { "ready", _ready },
                            { "protocol", ProtocolVersion },
                            { "session_id", _sessionId },
                            { "pid", GetCurrentPid() }
                        };
                    }
                    SendResult(req, res);
                }
                catch (Exception ex)
                {
                    SendError(req, ErrOperationFailed, ex.Message, null);
                }
                return;
            }

            if (req.Method == "rpc.quiesce")
            {
                int durationMs = GetIntParam(req.Params, "duration_ms", 0);
                double untilMs = GetMonotonicMs() + Math.Max(0, durationMs);
                if (untilMs > _quiesceUntilMonoMs)
                {
                    _quiesceUntilMonoMs = untilMs;
                }
                SendResult(req, new Dictionary<string, object>
                {
                    { "status", "QUIESCED" },
                    { "duration_ms", durationMs },
                    { "until_mono_ms", untilMs }
                });
                return;
            }

            bool terminal = req.Method == "rpc.schedule_terminal";
            if (req.Method == "rpc.call" || terminal)
            {
                string opName = GetStringParam(req.Params, "operation");
                if (string.IsNullOrEmpty(opName))
                {
                    SendError(req, ErrInvalidParams, "Missing required parameter 'operation'", null);
                    return;
                }
                bool hasSync = _syncHandlers.TryGetValue(opName, out Action<RpcContext> syncHandler);
                bool hasCo = _coroutineHandlers.TryGetValue(opName, out Func<RpcContext, IEnumerator> coHandler);
                if (!hasSync && !hasCo)
                {
                    SendError(req, ErrMethodNotFound, "Unknown operation: " + opName, null);
                    return;
                }

                RpcContext ctx = BuildContext(opName, req.Params);
                if (terminal)
                {
                    int delayMs = Math.Max(0, GetIntParam(req.Params, "delay_ms", 20));
                    var ack = new Dictionary<string, object>
                    {
                        { "status", "TRIGGER_SCHEDULED" },
                        { "operation", opName },
                        { "pid", GetCurrentPid() },
                        { "delay_ms", delayMs },
                        { "metadata", new Dictionary<string, object> { { "session_id", _sessionId } } }
                    };

                    // Flush phase-1 acknowledgement synchronously before executing the terminal action.
                    SendResult(req, ack);
                    StartRoutine(ExecuteTerminalAfterDelay(delayMs, ctx, syncHandler, coHandler));
                    return;
                }
                if (hasCo)
                {
                    StartRoutine(ExecuteCoroutineStep(req, ctx, coHandler));
                    return;
                }

                double startedMs = GetMonotonicMs();
                try
                {
                    syncHandler(ctx);
                    double completedMs = GetMonotonicMs();
                    SendResult(req, BuildCallResultPayload(ctx, startedMs, completedMs));
                }
                catch (Exception ex)
                {
                    SendError(req, ErrOperationFailed, ex.Message, new Dictionary<string, object>
                    {
                        { "operation", opName },
                        { "error_type", ex.GetType().Name }
                    });
                }
                return;
            }

            SendError(req, ErrMethodNotFound, "Unknown RPC method: " + req.Method, null);
        }

        private IEnumerator ExecuteCoroutineStep(
            PendingRequest req,
            RpcContext ctx,
            Func<RpcContext, IEnumerator> handler)
        {
            _activeCoroutines++;
            double startedMs = GetMonotonicMs();
            Exception failure = null;
            IEnumerator routine = null;

            try
            {
                routine = handler(ctx);
            }
            catch (Exception ex)
            {
                failure = ex;
            }

            if (failure == null && routine != null)
            {
                while (true)
                {
                    object current = null;
                    bool hasNext;
                    try
                    {
                        hasNext = routine.MoveNext();
                        if (hasNext)
                        {
                            current = routine.Current;
                        }
                    }
                    catch (Exception ex)
                    {
                        failure = ex;
                        break;
                    }
                    if (!hasNext)
                    {
                        break;
                    }
                    yield return current;
                }
            }

            double completedMs = GetMonotonicMs();
            _activeCoroutines--;

            if (failure != null)
            {
                SendError(req, ErrOperationFailed, failure.Message, new Dictionary<string, object>
                {
                    { "operation", ctx.Operation },
                    { "error_type", failure.GetType().Name }
                });
            }
            else
            {
                SendResult(req, BuildCallResultPayload(ctx, startedMs, completedMs));
            }
        }

        private IEnumerator ExecuteTerminalAfterDelay(
            int delayMs,
            RpcContext ctx,
            Action<RpcContext> syncHandler,
            Func<RpcContext, IEnumerator> coHandler)
        {
            _activeCoroutines++;
            try
            {
                if (delayMs > 0)
                {
                    yield return WaitForDelay(delayMs);
                }
                else
                {
                    yield return null;
                }

                if (syncHandler != null)
                {
                    try
                    {
                        syncHandler(ctx);
                    }
                    catch (Exception ex)
                    {
                        EmitDiagnostic("Terminal operation exception: " + ex.Message);
                    }
                }
                else if (coHandler != null)
                {
                    IEnumerator routine = null;
                    try
                    {
                        routine = coHandler(ctx);
                    }
                    catch (Exception ex)
                    {
                        EmitDiagnostic("Terminal operation exception: " + ex.Message);
                    }

                    if (routine != null)
                    {
                        while (true)
                        {
                            object current = null;
                            bool hasNext = false;
                            try
                            {
                                hasNext = routine.MoveNext();
                                if (hasNext)
                                {
                                    current = routine.Current;
                                }
                            }
                            catch (Exception ex)
                            {
                                EmitDiagnostic("Terminal operation exception: " + ex.Message);
                                break;
                            }
                            if (!hasNext)
                            {
                                break;
                            }
                            yield return current;
                        }
                    }
                }
            }
            finally
            {
                _activeCoroutines--;
                StopTransport();
            }
        }

        private RpcContext BuildContext(string opName, Dictionary<string, object> parameters)
        {
            return new RpcContext
            {
                Operation = opName,
                Args = GetDictParam(parameters, "args"),
                Context = GetDictParam(parameters, "context")
            };
        }

        private Dictionary<string, object> BuildHelloPayload()
        {
            var ops = new List<object>();
            foreach (string key in _syncHandlers.Keys)
            {
                ops.Add(key);
            }
            foreach (string key in _coroutineHandlers.Keys)
            {
                ops.Add(key);
            }
            return new Dictionary<string, object>
            {
                { "protocol", ProtocolVersion },
                { "engine", EngineName },
                { "engine_version", EngineVersion },
                { "platform", PlatformName },
                { "session_id", _sessionId },
                { "pid", GetCurrentPid() },
                { "ready", _ready },
                { "operations", ops },
                { "metadata", new Dictionary<string, object>(_helloMetadata) }
            };
        }

        private static Dictionary<string, object> BuildCallResultPayload(
            RpcContext ctx,
            double startedMs,
            double completedMs)
        {
            var events = new List<object>(ctx.ObservedEvents.Count);
            for (int i = 0; i < ctx.ObservedEvents.Count; i++)
            {
                events.Add(ctx.ObservedEvents[i].ToDictionary());
            }
            return new Dictionary<string, object>
            {
                { "status", ctx.Status ?? "COMPLETED" },
                { "operation", ctx.Operation },
                { "started_mono_ms", startedMs },
                { "completed_mono_ms", completedMs },
                { "expected_input", ctx.ExpectedInput },
                { "observed_events", events },
                { "return_data", ctx.ReturnData }
            };
        }

        private static bool IsValidJsonRpcId(object idVal)
        {
            if (idVal == null || idVal is string || idVal is long || idVal is int)
            {
                return true;
            }
            if (idVal is double d)
            {
                return !double.IsNaN(d) && !double.IsInfinity(d);
            }
            if (idVal is float f)
            {
                return !float.IsNaN(f) && !float.IsInfinity(f);
            }
            return false;
        }

        public void EnqueueJsonMessage(string json, Action<string> reply)
        {
            object rawParsed;
            try
            {
                rawParsed = MiniJson.Deserialize(json);
            }
            catch (Exception ex)
            {
                reply?.Invoke(MiniJson.Serialize(BuildErrorEnvelope(null, ErrParseError, "Parse error: " + ex.Message, null)));
                return;
            }

            if (!(rawParsed is Dictionary<string, object> msg))
            {
                reply?.Invoke(MiniJson.Serialize(BuildErrorEnvelope(null, ErrInvalidRequest, "JSON-RPC request must be a JSON object", null)));
                return;
            }

            bool hasId = msg.TryGetValue("id", out object reqId);
            if (hasId && !IsValidJsonRpcId(reqId))
            {
                reply?.Invoke(MiniJson.Serialize(BuildErrorEnvelope(null, ErrInvalidRequest, "Invalid JSON-RPC id", null)));
                return;
            }

            if (!msg.TryGetValue("method", out object methodObj)
                || !(methodObj is string method)
                || string.IsNullOrEmpty(method))
            {
                object errId = hasId ? reqId : null;
                reply?.Invoke(MiniJson.Serialize(BuildErrorEnvelope(errId, ErrInvalidRequest, "Missing or invalid JSON-RPC 'method'", null)));
                return;
            }

            Dictionary<string, object> parameters;
            if (!msg.TryGetValue("params", out object rawParams) || rawParams == null)
            {
                parameters = new Dictionary<string, object>();
            }
            else if (rawParams is Dictionary<string, object> paramDict)
            {
                parameters = paramDict;
            }
            else
            {
                if (hasId)
                {
                    reply?.Invoke(MiniJson.Serialize(BuildErrorEnvelope(reqId, ErrInvalidParams, "params must be a JSON object", null)));
                }
                return;
            }

            var pending = new PendingRequest
            {
                HasId = hasId,
                RequestId = reqId,
                Method = method,
                Params = parameters,
                Reply = reply
            };
            Interlocked.Increment(ref _pendingCount);
            _inboundQueue.Enqueue(pending);
        }

        private static void SendResult(PendingRequest req, Dictionary<string, object> result)
        {
            if (!req.HasId || req.Reply == null)
            {
                return;
            }
            var envelope = new Dictionary<string, object>
            {
                { "jsonrpc", "2.0" },
                { "id", req.RequestId },
                { "result", result }
            };
            req.Reply(MiniJson.Serialize(envelope));
        }

        private static void SendError(
            PendingRequest req,
            int code,
            string message,
            Dictionary<string, object> data)
        {
            if (!req.HasId || req.Reply == null)
            {
                return;
            }
            req.Reply(MiniJson.Serialize(BuildErrorEnvelope(req.RequestId, code, message, data)));
        }

        private static Dictionary<string, object> BuildErrorEnvelope(
            object reqId,
            int code,
            string message,
            Dictionary<string, object> data)
        {
            var err = new Dictionary<string, object>
            {
                { "code", code },
                { "message", message ?? "Unknown error" }
            };
            if (data != null)
            {
                err["data"] = data;
            }
            return new Dictionary<string, object>
            {
                { "jsonrpc", "2.0" },
                { "id", reqId },
                { "error", err }
            };
        }

        protected virtual double GetMonotonicMs()
        {
            return _monoClock.Elapsed.TotalMilliseconds;
        }

        protected virtual int GetCurrentPid()
        {
            try
            {
                return Process.GetCurrentProcess().Id;
            }
            catch
            {
                return 0;
            }
        }

        private static string GetStringParam(Dictionary<string, object> dict, string key)
        {
            if (dict != null && dict.TryGetValue(key, out object val) && val != null)
            {
                return Convert.ToString(val, CultureInfo.InvariantCulture);
            }
            return string.Empty;
        }

        private static int GetIntParam(Dictionary<string, object> dict, string key, int defaultValue)
        {
            if (dict != null && dict.TryGetValue(key, out object val) && val != null)
            {
                try
                {
                    return Convert.ToInt32(val, CultureInfo.InvariantCulture);
                }
                catch
                {
                    return defaultValue;
                }
            }
            return defaultValue;
        }

        private static Dictionary<string, object> GetDictParam(Dictionary<string, object> dict, string key)
        {
            if (dict != null && dict.TryGetValue(key, out object val) && val is Dictionary<string, object> sub)
            {
                return sub;
            }
            return new Dictionary<string, object>();
        }

        protected void EmitDiagnostic(string message)
        {
            _diagnosticSink?.Invoke(message);
        }

        public string BuildHelloNotification()
        {
            var helloNotif = new Dictionary<string, object>
            {
                { "jsonrpc", "2.0" },
                { "method", "rpc.hello" },
                { "params", BuildHelloPayload() }
            };
            return MiniJson.Serialize(helloNotif);
        }

        /// <summary>
        /// Minimal zero-dependency JSON codec supporting objects, arrays, strings, numbers, bools, and null.
        /// </summary>
        private static class MiniJson
        {
            public static object Deserialize(string json)
            {
                if (json == null)
                {
                    throw new FormatException("JSON input is null");
                }
                int idx = 0;
                object result = ParseValue(json, ref idx);
                SkipWs(json, ref idx);
                if (idx != json.Length)
                {
                    throw new FormatException("Unexpected trailing characters in JSON");
                }
                return result;
            }

            public static string Serialize(object obj)
            {
                var sb = new StringBuilder(128);
                WriteValue(sb, obj);
                return sb.ToString();
            }

            private static void SkipWs(string s, ref int i)
            {
                while (i < s.Length)
                {
                    char c = s[i];
                    if (c == ' ' || c == '\t' || c == '\r' || c == '\n')
                    {
                        i++;
                    }
                    else
                    {
                        break;
                    }
                }
            }

            private static object ParseValue(string s, ref int i)
            {
                SkipWs(s, ref i);
                if (i >= s.Length)
                {
                    throw new FormatException("Unexpected end of JSON");
                }
                char c = s[i];
                if (c == '{') return ParseObject(s, ref i);
                if (c == '[') return ParseArray(s, ref i);
                if (c == '"') return ParseString(s, ref i);
                if (c == 't' && s.IndexOf("true", i, StringComparison.Ordinal) == i) { i += 4; return true; }
                if (c == 'f' && s.IndexOf("false", i, StringComparison.Ordinal) == i) { i += 5; return false; }
                if (c == 'n' && s.IndexOf("null", i, StringComparison.Ordinal) == i) { i += 4; return null; }
                return ParseNumber(s, ref i);
            }

            private static Dictionary<string, object> ParseObject(string s, ref int i)
            {
                var obj = new Dictionary<string, object>(StringComparer.Ordinal);
                i++; // '{'
                SkipWs(s, ref i);
                if (i < s.Length && s[i] == '}')
                {
                    i++;
                    return obj;
                }
                while (i < s.Length)
                {
                    SkipWs(s, ref i);
                    string key = ParseString(s, ref i);
                    SkipWs(s, ref i);
                    if (i >= s.Length || s[i] != ':')
                    {
                        throw new FormatException("Expected ':' in JSON object");
                    }
                    i++;
                    obj[key] = ParseValue(s, ref i);
                    SkipWs(s, ref i);
                    if (i >= s.Length) break;
                    if (s[i] == '}') { i++; return obj; }
                    if (s[i] != ',') throw new FormatException("Expected ',' in JSON object");
                    i++;
                }
                throw new FormatException("Unterminated JSON object");
            }

            private static List<object> ParseArray(string s, ref int i)
            {
                var list = new List<object>();
                i++; // '['
                SkipWs(s, ref i);
                if (i < s.Length && s[i] == ']')
                {
                    i++;
                    return list;
                }
                while (i < s.Length)
                {
                    list.Add(ParseValue(s, ref i));
                    SkipWs(s, ref i);
                    if (i >= s.Length) break;
                    if (s[i] == ']') { i++; return list; }
                    if (s[i] != ',') throw new FormatException("Expected ',' in JSON array");
                    i++;
                }
                throw new FormatException("Unterminated JSON array");
            }

            private static string ParseString(string s, ref int i)
            {
                if (i >= s.Length || s[i] != '"')
                {
                    throw new FormatException("Expected '\"' starting JSON string");
                }
                i++;
                var sb = new StringBuilder();
                while (i < s.Length)
                {
                    char c = s[i++];
                    if (c == '"') return sb.ToString();
                    if (c != '\\')
                    {
                        sb.Append(c);
                        continue;
                    }
                    if (i >= s.Length) throw new FormatException("Unterminated escape");
                    char esc = s[i++];
                    switch (esc)
                    {
                        case '"': sb.Append('"'); break;
                        case '\\': sb.Append('\\'); break;
                        case '/': sb.Append('/'); break;
                        case 'b': sb.Append('\b'); break;
                        case 'f': sb.Append('\f'); break;
                        case 'n': sb.Append('\n'); break;
                        case 'r': sb.Append('\r'); break;
                        case 't': sb.Append('\t'); break;
                        case 'u':
                            if (i + 4 > s.Length) throw new FormatException("Invalid unicode escape");
                            string hex = s.Substring(i, 4);
                            sb.Append((char)Convert.ToInt32(hex, 16));
                            i += 4;
                            break;
                        default:
                            throw new FormatException("Unknown escape character: " + esc);
                    }
                }
                throw new FormatException("Unterminated JSON string");
            }

            private static object ParseNumber(string s, ref int i)
            {
                int start = i;
                bool isFloat = false;
                while (i < s.Length)
                {
                    char c = s[i];
                    if ((c >= '0' && c <= '9') || c == '-' || c == '+')
                    {
                        i++;
                    }
                    else if (c == '.' || c == 'e' || c == 'E')
                    {
                        isFloat = true;
                        i++;
                    }
                    else
                    {
                        break;
                    }
                }
                string token = s.Substring(start, i - start);
                if (!isFloat && long.TryParse(token, NumberStyles.Integer, CultureInfo.InvariantCulture, out long lval))
                {
                    return lval;
                }
                return double.Parse(token, NumberStyles.Float, CultureInfo.InvariantCulture);
            }

            private static void WriteValue(StringBuilder sb, object val)
            {
                if (val == null) { sb.Append("null"); return; }
                if (val is bool b) { sb.Append(b ? "true" : "false"); return; }
                if (val is string str) { WriteString(sb, str); return; }
                if (val is IDictionary dict)
                {
                    sb.Append('{');
                    bool first = true;
                    foreach (DictionaryEntry entry in dict)
                    {
                        if (!first) sb.Append(',');
                        first = false;
                        WriteString(sb, Convert.ToString(entry.Key, CultureInfo.InvariantCulture));
                        sb.Append(':');
                        WriteValue(sb, entry.Value);
                    }
                    sb.Append('}');
                    return;
                }
                if (val is IList list)
                {
                    sb.Append('[');
                    for (int i = 0; i < list.Count; i++)
                    {
                        if (i > 0) sb.Append(',');
                        WriteValue(sb, list[i]);
                    }
                    sb.Append(']');
                    return;
                }
                if (val is double d)
                {
                    sb.Append(double.IsNaN(d) || double.IsInfinity(d) ? "0" : d.ToString("R", CultureInfo.InvariantCulture));
                    return;
                }
                if (val is float f)
                {
                    sb.Append(float.IsNaN(f) || float.IsInfinity(f) ? "0" : f.ToString("R", CultureInfo.InvariantCulture));
                    return;
                }
                sb.Append(Convert.ToString(val, CultureInfo.InvariantCulture));
            }

            private static void WriteString(StringBuilder sb, string str)
            {
                sb.Append('"');
                for (int i = 0; i < str.Length; i++)
                {
                    char c = str[i];
                    switch (c)
                    {
                        case '"': sb.Append("\\\""); break;
                        case '\\': sb.Append("\\\\"); break;
                        case '\b': sb.Append("\\b"); break;
                        case '\f': sb.Append("\\f"); break;
                        case '\n': sb.Append("\\n"); break;
                        case '\r': sb.Append("\\r"); break;
                        case '\t': sb.Append("\\t"); break;
                        default:
                            if (c < ' ')
                            {
                                sb.Append("\\u");
                                sb.Append(((int)c).ToString("x4", CultureInfo.InvariantCulture));
                            }
                            else
                            {
                                sb.Append(c);
                            }
                            break;
                    }
                }
                sb.Append('"');
            }
        }
    }

#if !UNITY_WEBGL || UNITY_EDITOR || TICKRPC_CORE_ONLY
    /// <summary>Reusable native TCP transport. Subclasses only supply engine hooks.</summary>
    public abstract class TickRpcTcpSession : TickRpcSession
    {
        private const int InitialReceiveBufferBytes = 16 * 1024;
        private readonly object _sendLock = new object();
        private sealed class ClientSession
        {
            public long ConnectionId;
            public TcpClient Client;
            public NetworkStream Stream;
            public Thread ReaderThread;
        }

        private TcpListener _listener;
        private Thread _acceptThread;
        private ClientSession _activeSession;
        private readonly List<ClientSession> _sessions = new List<ClientSession>();
        private long _nextConnectionId;
        private volatile bool _running;
        private readonly byte[] _lengthPrefixScratch = new byte[4];

        public int ListeningPort { get; private set; }

        public void StartTcp(string host = "127.0.0.1", int port = DefaultTcpPort)
        {
            StopTransport();
            IPAddress bindAddr = string.IsNullOrEmpty(host) ? IPAddress.Loopback : IPAddress.Parse(host);
            _listener = new TcpListener(bindAddr, port);
            _listener.Start(4);
            ListeningPort = ((IPEndPoint)_listener.LocalEndpoint).Port;
            _running = true;
            _acceptThread = new Thread(AcceptLoop)
            {
                IsBackground = true,
                Name = "TickRpc-Accept"
            };
            _acceptThread.Start();
            EmitDiagnostic("LISTENING tcp://" + bindAddr + ":" + ListeningPort);
        }

        public override void StopTransport()
        {
            _running = false;
            TcpListener listener = _listener;
            _listener = null;
            try
            {
                listener?.Stop();
            }
            catch
            {
                // Ignore shutdown race.
            }

            Thread acceptToJoin = _acceptThread;
            _acceptThread = null;

            List<ClientSession> sessionsToJoin;
            lock (_sendLock)
            {
                _activeSession = null;
                sessionsToJoin = new List<ClientSession>(_sessions);
                _sessions.Clear();
            }

            for (int i = 0; i < sessionsToJoin.Count; i++)
            {
                SafeCloseTcpClient(sessionsToJoin[i].Client, sessionsToJoin[i].Stream);
            }

            Thread current = Thread.CurrentThread;
            if (acceptToJoin != null && !ReferenceEquals(acceptToJoin, current))
            {
                try
                {
                    acceptToJoin.Join(2000);
                }
                catch
                {
                    // Ignore join interruption.
                }
            }

            for (int i = 0; i < sessionsToJoin.Count; i++)
            {
                Thread rt = sessionsToJoin[i].ReaderThread;
                if (rt != null && !ReferenceEquals(rt, current))
                {
                    try
                    {
                        rt.Join(2000);
                    }
                    catch
                    {
                        // Ignore join interruption.
                    }
                }
            }
        }

        private void AcceptLoop()
        {
            while (_running)
            {
                TcpClient client;
                try
                {
                    TcpListener listener = _listener;
                    if (listener == null)
                    {
                        break;
                    }
                    client = listener.AcceptTcpClient();
                }
                catch
                {
                    if (!_running)
                    {
                        break;
                    }
                    continue;
                }
                if (client == null)
                {
                    break;
                }

                ClientSession session;
                try
                {
                    client.NoDelay = true;
                    NetworkStream stream = client.GetStream();
                    session = new ClientSession
                    {
                        Client = client,
                        Stream = stream
                    };
                }
                catch
                {
                    SafeCloseTcpClient(client, null);
                    continue;
                }

                lock (_sendLock)
                {
                    if (!_running)
                    {
                        SafeCloseTcpClient(session.Client, session.Stream);
                        break;
                    }
                    if (_activeSession != null)
                    {
                        SafeCloseTcpClient(_activeSession.Client, _activeSession.Stream);
                        _activeSession = null;
                    }
                    for (int i = _sessions.Count - 1; i >= 0; i--)
                    {
                        Thread rt = _sessions[i].ReaderThread;
                        if (rt != null && !rt.IsAlive)
                        {
                            _sessions.RemoveAt(i);
                        }
                    }
                    session.ConnectionId = ++_nextConnectionId;
                    _activeSession = session;
                    Thread readerThread = new Thread(() => ReceiveLoop(session))
                    {
                        IsBackground = true,
                        Name = "TickRpc-Recv-" + session.ConnectionId
                    };
                    session.ReaderThread = readerThread;
                    _sessions.Add(session);
                    readerThread.Start();
                }
            }
        }

        private void ReceiveLoop(ClientSession session)
        {
            TcpClient client = session.Client;
            NetworkStream stream = session.Stream;
            byte[] buffer = new byte[InitialReceiveBufferBytes];
            int buffered = 0;

            try
            {
                while (_running && client != null && client.Connected)
                {
                    if (buffered < 4)
                    {
                        int n = stream.Read(buffer, buffered, buffer.Length - buffered);
                        if (n <= 0)
                        {
                            break;
                        }
                        buffered += n;
                        continue;
                    }

                    int frameLength = (buffer[0] << 24)
                        | (buffer[1] << 16)
                        | (buffer[2] << 8)
                        | buffer[3];
                    if (frameLength <= 0 || frameLength > MaxFrameBytes)
                    {
                        EmitDiagnostic("Invalid incoming frame length: " + frameLength);
                        break;
                    }

                    int totalNeeded = 4 + frameLength;
                    if (totalNeeded > buffer.Length)
                    {
                        byte[] grown = new byte[Math.Max(totalNeeded, buffer.Length * 2)];
                        Buffer.BlockCopy(buffer, 0, grown, 0, buffered);
                        buffer = grown;
                    }

                    while (buffered < totalNeeded)
                    {
                        int n = stream.Read(buffer, buffered, buffer.Length - buffered);
                        if (n <= 0)
                        {
                            return;
                        }
                        buffered += n;
                    }

                    string json = Encoding.UTF8.GetString(buffer, 4, frameLength);
                    int remaining = buffered - totalNeeded;
                    if (remaining > 0)
                    {
                        Buffer.BlockCopy(buffer, totalNeeded, buffer, 0, remaining);
                    }
                    buffered = remaining;

                    ClientSession replySession = session;
                    EnqueueJsonMessage(json, payload => SendTcpFrame(replySession, payload));
                }
            }
            catch
            {
                // Peer disconnect terminates this receive loop silently.
            }
            finally
            {
                lock (_sendLock)
                {
                    if (ReferenceEquals(_activeSession, session))
                    {
                        _activeSession = null;
                    }
                    _sessions.Remove(session);
                }
                SafeCloseTcpClient(client, stream);
            }
        }

        private void SendTcpFrame(ClientSession session, string json)
        {
            if (session == null || !_running)
            {
                return;
            }
            byte[] body = Encoding.UTF8.GetBytes(json);
            if (body.Length <= 0 || body.Length > MaxFrameBytes)
            {
                return;
            }
            lock (_sendLock)
            {
                if (!_running || !ReferenceEquals(_activeSession, session) || session.Stream == null)
                {
                    return;
                }
                try
                {
                    int len = body.Length;
                    _lengthPrefixScratch[0] = (byte)((len >> 24) & 0xFF);
                    _lengthPrefixScratch[1] = (byte)((len >> 16) & 0xFF);
                    _lengthPrefixScratch[2] = (byte)((len >> 8) & 0xFF);
                    _lengthPrefixScratch[3] = (byte)(len & 0xFF);
                    session.Stream.Write(_lengthPrefixScratch, 0, 4);
                    session.Stream.Write(body, 0, body.Length);
                    session.Stream.Flush();
                }
                catch
                {
                    // Ignore write errors after disconnect.
                }
            }
        }

        private static void SafeCloseTcpClient(TcpClient client, NetworkStream stream)
        {
            try
            {
                client?.Client?.Shutdown(SocketShutdown.Both);
            }
            catch
            {
                // Ignore socket shutdown error.
            }
            try
            {
                stream?.Close();
            }
            catch
            {
                // Ignore close error.
            }
            try
            {
                client?.Close();
            }
            catch
            {
                // Ignore close error.
            }
        }
    }
#endif

#if !TICKRPC_CORE_ONLY
    /// <summary>
    /// Zero-dependency TickRPC host for Unity (Native TCP listener + WebGL/MiniGame Reverse WS).
    /// Idle frames perform only a single atomic read with zero locks and zero managed allocations.
    /// Diagnostic messages are delivered exclusively via optional callback or JSON-RPC responses.
    /// </summary>
    public sealed class TickRpcHost : MonoBehaviour
    {
        public const string ProtocolVersion = TickRpcSession.ProtocolVersion;
        public const int DefaultTcpPort = TickRpcSession.DefaultTcpPort;
        public const int MaxFrameBytes = TickRpcSession.MaxFrameBytes;

#if UNITY_WEBGL && !UNITY_EDITOR
        [DllImport("__Internal")]
        private static extern void TickRpcWsConnect(
            string url,
            string gameObjectName,
            string onOpenMethod,
            string onMessageMethod,
            string onCloseMethod);

        [DllImport("__Internal")]
        private static extern void TickRpcWsSend(string text);

        [DllImport("__Internal")]
        private static extern void TickRpcWsClose();

        private sealed class UnitySession : TickRpcSession
#else
        private sealed class UnitySession : TickRpcTcpSession
#endif
        {
            private readonly TickRpcHost _host;
            public UnitySession(TickRpcHost host) { _host = host; }

            protected override string EngineName => "unity";
            protected override string EngineVersion => Application.unityVersion;
            protected override string PlatformName => Application.platform.ToString();
            protected override void StartRoutine(IEnumerator routine) => _host.StartCoroutine(routine);
            protected override object WaitForDelay(int milliseconds) => new WaitForSecondsRealtime(milliseconds / 1000f);

#if UNITY_WEBGL && !UNITY_EDITOR
            private bool _wsConnected;
            protected override int GetCurrentPid() => 0;
            public int ListeningPort => 0;
            public void StartTcp(string host, int port)
            {
                EmitDiagnostic("TCP listen mode is unavailable in WebGL builds; call StartReverseWs instead.");
            }

            public void StartReverseWs(string url)
            {
                TickRpcWsConnect(url, _host.gameObject.name, "OnWsOpen", "OnWsMessage", "OnWsClose");
            }

            public override void StopTransport()
            {
                if (!_wsConnected) return;
                _wsConnected = false;
                TickRpcWsClose();
            }

            public void OnOpen()
            {
                _wsConnected = true;
                TickRpcWsSend(BuildHelloNotification());
            }

            public void OnMessage(string json)
            {
                EnqueueJsonMessage(json, payload => { if (_wsConnected) TickRpcWsSend(payload); });
            }

            public void OnClose() { _wsConnected = false; }
#else
            public void StartReverseWs(string url)
            {
                EmitDiagnostic("Reverse WebSocket native stub: use WebGL jslib build target or StartTcp.");
            }
#endif
        }

        private UnitySession _session;
        private UnitySession Session => _session ?? (_session = new UnitySession(this));
        private void Awake() { if (_session == null) _session = new UnitySession(this); }
        private void Update() { _session.Tick(); }
        private void OnDestroy() { _session?.StopTransport(); }

        public int ListeningPort => Session.ListeningPort;
        public bool IsReady => Session.IsReady;
        public string SessionId => Session.SessionId;
        public bool IsQuiescing => Session.IsQuiescing;

        public void Configure(
            string sessionId = "",
            bool ready = true,
            Dictionary<string, object> metadata = null,
            Action<string> diagnosticSink = null)
            => Session.Configure(sessionId, ready, metadata, diagnosticSink);

        public void SetReady(bool ready) => Session.SetReady(ready);
        public void SetEnsureReadyHandler(Func<Dictionary<string, object>, Dictionary<string, object>> handler)
            => Session.SetEnsureReadyHandler(handler);
        public void RegisterOperation(string name, Action<RpcContext> handler) => Session.RegisterOperation(name, handler);
        public void RegisterCoroutine(string name, Func<RpcContext, IEnumerator> handler) => Session.RegisterCoroutine(name, handler);
        public void StartTcp(string host = "127.0.0.1", int port = DefaultTcpPort) => Session.StartTcp(host, port);
        public void StartReverseWs(string wsUrl) => Session.StartReverseWs(wsUrl);
        public void StopTransport() => Session.StopTransport();

#if UNITY_WEBGL && !UNITY_EDITOR
        public void OnWsOpen(string _) => Session.OnOpen();
        public void OnWsMessage(string json) => Session.OnMessage(json);
        public void OnWsClose(string _) => Session.OnClose();
#endif
    }
#endif
}

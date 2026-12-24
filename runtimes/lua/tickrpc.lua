-- Zero-dependency modular TickRPC client for Cocos2d-x Lua.
-- Strictly avoids global variable writes (compatible with CC_DISABLE_GLOBAL).

local string_byte = string.byte
local string_char = string.char
local string_find = string.find
local string_format = string.format
local string_gsub = string.gsub
local string_sub = string.sub
local table_concat = table.concat
local table_sort = table.sort
local math_floor = math.floor
local math_max = math.max
local os_clock = os.clock
local pairs = pairs
local ipairs = ipairs
local type = type
local tostring = tostring
local tonumber = tonumber
local pcall = pcall
local require = require
local setmetatable = setmetatable
local getmetatable = getmetatable
local rawget = rawget

-- Optional cjson.safe with pure-Lua fallback codec.
-- Share cjson.empty_array_mt when present so empty observed_events / operations serialize as [].
local has_cjson, cjson_mod = pcall(require, "cjson.safe")
local ARRAY_MT = (has_cjson and type(cjson_mod) == "table" and cjson_mod.empty_array_mt) or {}
local JSON_NULL = (has_cjson and type(cjson_mod) == "table" and cjson_mod.null) or {}
local function mark_array(tbl)
    return setmetatable(tbl, ARRAY_MT)
end

local PROTOCOL_VERSION = "tickrpc/v1"
local ERR_PARSE_ERROR = -32700
local ERR_INVALID_REQUEST = -32600
local ERR_METHOD_NOT_FOUND = -32601
local ERR_INVALID_PARAMS = -32602
local ERR_OPERATION_FAILED = -32000

local tickrpc = {
    PROTOCOL_VERSION = PROTOCOL_VERSION,
    null = JSON_NULL,
}

local function escape_json_string(str)
    local replacements = {
        ['"'] = '\\"',
        ['\\'] = '\\\\',
        ['\b'] = '\\b',
        ['\f'] = '\\f',
        ['\n'] = '\\n',
        ['\r'] = '\\r',
        ['\t'] = '\\t',
    }
    return '"' .. string_gsub(str, '[%c"\\]', function(ch)
        local mapped = replacements[ch]
        if mapped then
            return mapped
        end
        return string_format('\\u%04x', string_byte(ch))
    end) .. '"'
end

local function is_array(tbl)
    local count = 0
    local max_index = 0
    for k in pairs(tbl) do
        if type(k) ~= "number" or k <= 0 or math_floor(k) ~= k then
            return false, 0
        end
        count = count + 1
        if k > max_index then
            max_index = k
        end
    end
    if max_index ~= count then
        return false, 0
    end
    return true, count
end

local function is_json_object(val)
    if type(val) ~= "table" or val == JSON_NULL then
        return false
    end
    if getmetatable(val) == ARRAY_MT or #val > 0 then
        return false
    end
    return true
end

local function is_valid_jsonrpc_id(val)
    if val == nil or val == JSON_NULL or type(val) == "string" then
        return true
    end
    if type(val) == "number" then
        return val == val and val ~= 1 / 0 and val ~= -1 / 0
    end
    return false
end

local function codepoint_to_utf8(cp)
    if cp < 0 or cp > 0x10FFFF or (cp >= 0xD800 and cp <= 0xDFFF) then
        cp = 0xFFFD
    end
    if cp <= 0x7F then
        return string_char(cp)
    elseif cp <= 0x7FF then
        local b1 = 0xC0 + math_floor(cp / 64)
        local b2 = 0x80 + (cp % 64)
        return string_char(b1, b2)
    elseif cp <= 0xFFFF then
        local b1 = 0xE0 + math_floor(cp / 4096)
        local b2 = 0x80 + (math_floor(cp / 64) % 64)
        local b3 = 0x80 + (cp % 64)
        return string_char(b1, b2, b3)
    else
        local b1 = 0xF0 + math_floor(cp / 262144)
        local b2 = 0x80 + (math_floor(cp / 4096) % 64)
        local b3 = 0x80 + (math_floor(cp / 64) % 64)
        local b4 = 0x80 + (cp % 64)
        return string_char(b1, b2, b3, b4)
    end
end

local function encode_lua_value(val)
    local t = type(val)
    if val == nil or val == JSON_NULL then
        return "null"
    elseif t == "boolean" then
        return val and "true" or "false"
    elseif t == "number" then
        if val ~= val or val == 1 / 0 or val == -1 / 0 then
            return "0"
        end
        return tostring(val)
    elseif t == "string" then
        return escape_json_string(val)
    elseif t == "table" then
        if getmetatable(val) == ARRAY_MT then
            local parts = {}
            for i = 1, #val do
                parts[i] = encode_lua_value(val[i])
            end
            return "[" .. table_concat(parts, ",") .. "]"
        end
        local arr, len = is_array(val)
        if arr and len > 0 then
            local parts = {}
            for i = 1, len do
                parts[i] = encode_lua_value(val[i])
            end
            return "[" .. table_concat(parts, ",") .. "]"
        end
        local parts = {}
        local idx = 1
        for k, v in pairs(val) do
            parts[idx] = escape_json_string(tostring(k)) .. ":" .. encode_lua_value(v)
            idx = idx + 1
        end
        return "{" .. table_concat(parts, ",") .. "}"
    end
    return "null"
end

local function encode_json(value)
    if has_cjson and cjson_mod and cjson_mod.empty_array_mt then
        return cjson_mod.encode(value) or encode_lua_value(value)
    end
    return encode_lua_value(value)
end

-- Minimal pure-Lua JSON decoder used when cjson is unavailable.
local function decode_lua_json(src)
    local len = #src
    local pos = 1

    local function skip_ws()
        while pos <= len do
            local b = string_byte(src, pos)
            if b == 32 or b == 9 or b == 10 or b == 13 then
                pos = pos + 1
            else
                break
            end
        end
    end

    local parse_value

    local function parse_string()
        pos = pos + 1
        local chunks = {}
        local idx = 1
        while pos <= len do
            local ch = string_sub(src, pos, pos)
            if ch == '"' then
                pos = pos + 1
                return table_concat(chunks)
            elseif ch == "\\" then
                pos = pos + 1
                if pos > len then
                    return nil, "unterminated escape"
                end
                local esc = string_sub(src, pos, pos)
                pos = pos + 1
                if esc == '"' or esc == "\\" or esc == "/" then
                    chunks[idx] = esc
                elseif esc == "b" then
                    chunks[idx] = "\b"
                elseif esc == "f" then
                    chunks[idx] = "\f"
                elseif esc == "n" then
                    chunks[idx] = "\n"
                elseif esc == "r" then
                    chunks[idx] = "\r"
                elseif esc == "t" then
                    chunks[idx] = "\t"
                elseif esc == "u" then
                    local hex = string_sub(src, pos, pos + 3)
                    if #hex ~= 4 or not string_find(hex, "^%x%x%x%x$") then
                        return nil, "invalid unicode escape"
                    end
                    pos = pos + 4
                    local code = tonumber(hex, 16)
                    if code >= 0xD800 and code <= 0xDBFF then
                        if string_sub(src, pos, pos + 1) == "\\u" then
                            local low_hex = string_sub(src, pos + 2, pos + 5)
                            if #low_hex ~= 4 or not string_find(low_hex, "^%x%x%x%x$") then
                                return nil, "invalid unicode surrogate escape"
                            end
                            local low = tonumber(low_hex, 16)
                            if low >= 0xDC00 and low <= 0xDFFF then
                                pos = pos + 6
                                code = 0x10000 + (code - 0xD800) * 0x400 + (low - 0xDC00)
                            else
                                code = 0xFFFD
                            end
                        else
                            code = 0xFFFD
                        end
                    elseif code >= 0xDC00 and code <= 0xDFFF then
                        code = 0xFFFD
                    end
                    chunks[idx] = codepoint_to_utf8(code)
                else
                    return nil, "invalid escape sequence"
                end
                idx = idx + 1
            else
                chunks[idx] = ch
                idx = idx + 1
                pos = pos + 1
            end
        end
        return nil, "unterminated string"
    end

    local function parse_array()
        pos = pos + 1
        local arr = mark_array({})
        local idx = 1
        skip_ws()
        if string_sub(src, pos, pos) == "]" then
            pos = pos + 1
            return arr
        end
        while pos <= len do
            local val, err = parse_value()
            if err then
                return nil, err
            end
            arr[idx] = val
            idx = idx + 1
            skip_ws()
            local ch = string_sub(src, pos, pos)
            if ch == "]" then
                pos = pos + 1
                return arr
            elseif ch ~= "," then
                return nil, "expected ',' in array"
            end
            pos = pos + 1
        end
        return nil, "unterminated array"
    end

    local function parse_object()
        pos = pos + 1
        local obj = {}
        skip_ws()
        if string_sub(src, pos, pos) == "}" then
            pos = pos + 1
            return obj
        end
        while pos <= len do
            skip_ws()
            if string_sub(src, pos, pos) ~= '"' then
                return nil, "expected string key"
            end
            local key, kerr = parse_string()
            if kerr then
                return nil, kerr
            end
            skip_ws()
            if string_sub(src, pos, pos) ~= ":" then
                return nil, "expected ':'"
            end
            pos = pos + 1
            local val, verr = parse_value()
            if verr then
                return nil, verr
            end
            obj[key] = val
            skip_ws()
            local ch = string_sub(src, pos, pos)
            if ch == "}" then
                pos = pos + 1
                return obj
            elseif ch ~= "," then
                return nil, "expected ',' in object"
            end
            pos = pos + 1
        end
        return nil, "unterminated object"
    end

    parse_value = function()
        skip_ws()
        if pos > len then
            return nil, "unexpected end of JSON"
        end
        local ch = string_sub(src, pos, pos)
        if ch == "{" then
            return parse_object()
        elseif ch == "[" then
            return parse_array()
        elseif ch == '"' then
            return parse_string()
        elseif string_sub(src, pos, pos + 3) == "true" then
            pos = pos + 4
            return true
        elseif string_sub(src, pos, pos + 4) == "false" then
            pos = pos + 5
            return false
        elseif string_sub(src, pos, pos + 3) == "null" then
            pos = pos + 4
            return JSON_NULL
        else
            local _, end_pos = string_find(src, "^-?%d+%.?%d*[eE]?[+-]?%d*", pos)
            if not end_pos then
                return nil, "invalid JSON token"
            end
            local num_str = string_sub(src, pos, end_pos)
            local num_val = tonumber(num_str)
            if num_val == nil then
                return nil, "invalid JSON number"
            end
            pos = end_pos + 1
            return num_val
        end
    end

    local root, rerr = parse_value()
    if rerr then
        return nil, rerr
    end
    skip_ws()
    if pos <= len then
        return nil, "unexpected trailing characters"
    end
    return root, nil
end

local function decode_json(text)
    if type(text) ~= "string" then
        return nil, "JSON input must be a string"
    end
    if has_cjson and cjson_mod and cjson_mod.decode then
        local decoded, err = cjson_mod.decode(text)
        if decoded ~= nil then
            return decoded, nil
        end
        return nil, err or "Invalid JSON"
    end
    return decode_lua_json(text)
end

tickrpc._decode_lua_json = decode_lua_json
tickrpc._encode_lua_value = encode_lua_value

local function default_clock_ms()
    return os_clock() * 1000.0
end

-- Common session. Each class has its own method table; each instance owns its state.
local Agent = { engine_name = "lua" }
Agent.__index = Agent

function Agent:extend()
    local child = setmetatable({}, { __index = self })
    child.__index = child
    return child
end

function Agent:new(opts)
    local cfg = opts or {}
    return setmetatable({
        _engine = cfg.engine or self.engine_name,
        _engine_version = cfg.engine_version or "",
        _platform = cfg.platform or "unknown",
        _session_id = cfg.session_id or "",
        _pid = cfg.pid or 0,
        _ready = cfg.ready ~= false,
        _metadata = cfg.metadata or {},
        _ensure_ready = cfg.ensure_ready,
        _on_diagnostic = cfg.on_diagnostic,
        _ws_factory = cfg.ws_factory,
        _schedule_once = cfg.schedule_once or self.schedule_once,
        _clock_ms = cfg.clock_ms or default_clock_ms,
        _handlers = {},
        _socket = nil,
        _connected = false,
        _quiesce_until_ms = 0,
    }, self)
end

function Agent:create_socket(url)
    if self._ws_factory then return self._ws_factory(url) end
end

function Agent:bind_socket(ws, on_open, on_message, on_close)
    ws:on_open(on_open)
    ws:on_message(on_message)
    ws:on_close(on_close)
end

function Agent:send_text(ws, text)
    ws:send(text)
end

function Agent:_diag(msg)
    if self._on_diagnostic then
        self._on_diagnostic(msg)
    end
end

function Agent:set_ready(ready)
    self._ready = ready and true or false
end

function Agent:set_ensure_ready_handler(handler)
    self._ensure_ready = handler
end

function Agent:is_connected()
    return self._connected
end

function Agent:is_quiescing()
    return self._clock_ms() < self._quiesce_until_ms
end

function Agent:register_operation(name, handler, opts)
    if type(name) == "string" and name ~= "" and type(handler) == "function" then
        self._handlers[name] = {
            fn = handler,
            is_async = opts and opts.is_async or false,
        }
    end
end

function Agent:build_hello()
    local ops = {}
    local idx = 1
    for name in pairs(self._handlers) do
        ops[idx] = name
        idx = idx + 1
    end
    table_sort(ops)
    mark_array(ops)
    return {
        protocol = PROTOCOL_VERSION,
        engine = self._engine,
        engine_version = self._engine_version,
        platform = self._platform,
        session_id = self._session_id,
        pid = self._pid,
        ready = self._ready,
        operations = ops,
        metadata = self._metadata,
    }
end

function Agent:_send_json(payload)
    if not self._socket or not self._connected then
        return
    end
    local ok, encoded = pcall(encode_json, payload)
    if ok and encoded then
        pcall(function()
            self:send_text(self._socket, encoded)
        end)
    end
end

function Agent:_send_result(req_id, result, should_send)
    if should_send == false or (should_send == nil and req_id == nil) then
        return
    end
    local wire_id = req_id ~= nil and req_id or JSON_NULL
    self:_send_json({
        jsonrpc = "2.0",
        id = wire_id,
        result = result,
    })
end

function Agent:_send_error(req_id, code, message, data, should_send)
    if should_send == false or (should_send == nil and req_id == nil) then
        return
    end
    local wire_id = req_id ~= nil and req_id or JSON_NULL
    local err_obj = {
        code = code,
        message = tostring(message or "Unknown error"),
    }
    if data ~= nil then
        err_obj.data = data
    end
    self:_send_json({
        jsonrpc = "2.0",
        id = wire_id,
        error = err_obj,
    })
end

local function create_context(operation, args, context)
    local observed = mark_array({})
    local ctx = {
        operation = operation,
        args = is_json_object(args) and args or {},
        context = is_json_object(context) and context or {},
        expected_input = nil,
        status = "COMPLETED",
        return_data = {},
        observed_events = observed,
    }
    function ctx:record_observed_event(ev)
        if not is_json_object(ev) then
            return
        end
        observed[#observed + 1] = {
            hook = ev.hook or "",
            count = ev.count or 1,
            kind = ev.kind or "",
            frames = ev.frames or 0,
            message = ev.message or "",
            extra = is_json_object(ev.extra) and ev.extra or {},
        }
    end
    return ctx
end

function Agent:handle_raw_message(raw_text)
    local msg, derr = decode_json(raw_text)
    if derr ~= nil then
        self:_send_error(JSON_NULL, ERR_PARSE_ERROR, "Parse error: " .. tostring(derr), nil, true)
        return
    end
    if not is_json_object(msg) then
        self:_send_error(JSON_NULL, ERR_INVALID_REQUEST, "JSON-RPC request must be a JSON object", nil, true)
        return
    end
    local raw_id = rawget(msg, "id")
    local has_id = raw_id ~= nil
    if has_id and not is_valid_jsonrpc_id(raw_id) then
        self:_send_error(JSON_NULL, ERR_INVALID_REQUEST, "Invalid JSON-RPC id", nil, true)
        return
    end
    local req_id = has_id and raw_id or JSON_NULL
    local method = rawget(msg, "method")
    if type(method) ~= "string" or method == "" then
        self:_send_error(req_id, ERR_INVALID_REQUEST, "Missing or invalid JSON-RPC 'method'", nil, true)
        return
    end
    local raw_params = rawget(msg, "params")
    local params
    if raw_params == nil or raw_params == JSON_NULL then
        params = {}
    elseif is_json_object(raw_params) then
        params = raw_params
    else
        self:_send_error(req_id, ERR_INVALID_PARAMS, "params must be a JSON object", nil, has_id)
        return
    end

    if method == "rpc.hello" then
        self:_send_result(req_id, self:build_hello(), has_id)
        return
    end

    if method == "rpc.ensure_ready" then
        if type(self._ensure_ready) == "function" then
            local cfg_arg = is_json_object(params.config) and params.config or {}
            local ok, res = pcall(self._ensure_ready, cfg_arg)
            if ok then
                local out = {}
                if is_json_object(res) then
                    for k, v in pairs(res) do
                        out[k] = v
                    end
                end
                local ready_val = rawget(out, "ready")
                if type(ready_val) == "boolean" then
                    self._ready = ready_val
                elseif ready_val == nil or ready_val == JSON_NULL then
                    self._ready = true
                    out.ready = true
                else
                    self._ready = ready_val and true or false
                    out.ready = self._ready
                end
                self:_send_result(req_id, out, has_id)
            else
                self:_send_error(req_id, ERR_OPERATION_FAILED, tostring(res), nil, has_id)
            end
        else
            self:_send_result(req_id, {
                ready = self._ready,
                protocol = PROTOCOL_VERSION,
                session_id = self._session_id,
                pid = self._pid,
            }, has_id)
        end
        return
    end

    if method == "rpc.quiesce" then
        local duration_ms = math_max(0, tonumber(params.duration_ms) or 0)
        local until_ms = self._clock_ms() + duration_ms
        if until_ms > self._quiesce_until_ms then
            self._quiesce_until_ms = until_ms
        end
        self:_send_result(req_id, {
            status = "QUIESCED",
            duration_ms = duration_ms,
            until_mono_ms = until_ms,
        }, has_id)
        return
    end

    if method == "rpc.call" or method == "rpc.schedule_terminal" then
        local op_name = params.operation
        if type(op_name) ~= "string" or op_name == "" then
            self:_send_error(req_id, ERR_INVALID_PARAMS, "Missing required parameter 'operation'", nil, has_id)
            return
        end
        local entry = self._handlers[op_name]
        if not entry then
            self:_send_error(req_id, ERR_METHOD_NOT_FOUND, "Unknown operation: " .. op_name, nil, has_id)
            return
        end
        local ctx = create_context(op_name, params.args, params.context)
        if method == "rpc.schedule_terminal" then
            if not self._schedule_once then
                self:_send_error(req_id, ERR_OPERATION_FAILED, "Host scheduler unavailable", nil, has_id)
                return
            end
            local delay_ms = math_max(0, tonumber(params.delay_ms) or 20)

            -- Phase 1: send pre-confirmation before scheduling delayed termination.
            self:_send_result(req_id, {
                status = "TRIGGER_SCHEDULED",
                operation = op_name,
                pid = self._pid,
                delay_ms = delay_ms,
                metadata = { session_id = self._session_id },
            }, has_id)

            self._schedule_once(delay_ms / 1000.0, function()
                local ok, err = pcall(entry.fn, ctx)
                if not ok then
                    self:_diag("Terminal operation failed: " .. tostring(err))
                end
                self:close()
            end)
            return
        end

        local started_ms = self._clock_ms()

        local function finish(ok, ret)
            local completed_ms = self._clock_ms()
            if not ok then
                self:_send_error(req_id, ERR_OPERATION_FAILED, tostring(ret), { operation = op_name }, has_id)
                return
            end
            if is_json_object(ret) then
                for k, v in pairs(ret) do
                    ctx.return_data[k] = v
                end
            end
            self:_send_result(req_id, {
                status = ctx.status,
                operation = op_name,
                started_mono_ms = started_ms,
                completed_mono_ms = completed_ms,
                expected_input = ctx.expected_input ~= nil and ctx.expected_input or JSON_NULL,
                observed_events = ctx.observed_events,
                return_data = ctx.return_data,
            }, has_id)
        end

        if entry.is_async then
            local finished = false
            local function done(err, ret)
                if finished then
                    return
                end
                finished = true
                if err ~= nil then
                    finish(false, err)
                else
                    finish(true, ret)
                end
            end
            local ok, err = pcall(entry.fn, ctx, done)
            if not ok then
                done(err, nil)
            end
        else
            local ok, ret = pcall(entry.fn, ctx)
            finish(ok, ret)
        end
        return
    end

    self:_send_error(req_id, ERR_METHOD_NOT_FOUND, "Unknown RPC method: " .. method, nil, has_id)
end

function Agent:connect(ws_url)
    self:close()
    local ws = self:create_socket(ws_url)
    if not ws then
        self:_diag("No WebSocket client implementation available.")
        return false
    end

    self._socket = ws
    local function on_open()
        if self._socket ~= ws then
            return
        end
        self._connected = true
        self:_send_json({
            jsonrpc = "2.0",
            method = "rpc.hello",
            params = self:build_hello(),
        })
    end

    local function on_message(raw_text)
        if self._socket ~= ws then
            return
        end
        if type(raw_text) == "string" then
            self:handle_raw_message(raw_text)
        end
    end

    local function on_close()
        if self._socket ~= ws then
            return
        end
        self._connected = false
        self._socket = nil
    end

    self:bind_socket(ws, on_open, on_message, on_close)
    return true
end

function Agent:close()
    local ws = self._socket
    self._socket = nil
    self._connected = false
    if ws then
        pcall(function()
            ws:close()
        end)
    end
end

-- Cocos2d-x adapter. The base class never looks up engine globals.
local CocosAgent = Agent:extend()
CocosAgent.engine_name = "cocos2dx-lua"

function CocosAgent:create_socket(url)
    if self._ws_factory then return self._ws_factory(url) end
    local cc_env = rawget(_G, "cc")
    if cc_env and cc_env.WebSocket then return cc_env.WebSocket:create(url) end
end

function CocosAgent:bind_socket(ws, on_open, on_message, on_close)
    local cc_env = rawget(_G, "cc")
    local ev_open = (cc_env and cc_env.WEBSOCKET_OPEN) or 0
    local ev_message = (cc_env and cc_env.WEBSOCKET_MESSAGE) or 1
    local ev_close = (cc_env and cc_env.WEBSOCKET_CLOSE) or 2
    local ev_error = (cc_env and cc_env.WEBSOCKET_ERROR) or 3
    ws:registerScriptHandler(on_open, ev_open)
    ws:registerScriptHandler(on_message, ev_message)
    ws:registerScriptHandler(on_close, ev_close)
    ws:registerScriptHandler(on_close, ev_error)
end

function CocosAgent:send_text(ws, text)
    ws:sendString(text)
end

function CocosAgent.schedule_once(delay_s, fn)
    local cc_env = rawget(_G, "cc")
    if cc_env and cc_env.Director then
        local director = cc_env.Director:getInstance()
        local scheduler = director and director:getScheduler()
        if scheduler then
            local entry_id
            entry_id = scheduler:scheduleScriptFunc(function()
                scheduler:unscheduleScriptEntry(entry_id)
                fn()
            end, delay_s, false)
            return entry_id
        end
    end
    fn()
    return nil
end

tickrpc.AgentBase = Agent
tickrpc.CocosAgent = CocosAgent

function tickrpc.new_agent(opts)
    return CocosAgent:new(opts)
end

return tickrpc

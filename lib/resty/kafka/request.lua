-- Copyright (C) Dejiang Zhu(doujiang24)
local ffi = require "ffi"


local bit = require "bit"
local protocol_common = require "resty.kafka.protocol.common"


local setmetatable = setmetatable
local concat = table.concat
local rshift = bit.rshift
local band = bit.band
local bxor = bit.bxor
local char = string.char
local crc32 = ngx.crc32_long
local crc32c = protocol_common.crc32c
local ngx_now = ngx.now
local tonumber = tonumber
local floor = math.floor


local _M = {}
local mt = { __index = _M }

local MESSAGE_VERSION_0 = 0
local MESSAGE_VERSION_1 = 1
local MESSAGE_VERSION_2 = 2


local API_VERSION_V0 = 0
local API_VERSION_V1 = 1
local API_VERSION_V2 = 2
local API_VERSION_V3 = 3


_M.API_VERSION_V0 = 0
_M.API_VERSION_V1 = 1
_M.API_VERSION_V2 = 2
_M.API_VERSION_V3 = 3

_M.ProduceRequest = 0
_M.FetchRequest = 1
_M.OffsetRequest = 2
_M.MetadataRequest = 3
_M.OffsetCommitRequest = 8
_M.OffsetFetchRequest = 9
_M.ConsumerMetadataRequest = 10

_M.SaslHandshakeRequest = 17
_M.ApiVersionsRequest = 18
_M.SaslAuthenticateRequest = 36


local function str_int8(int)
    return char(band(int, 0xff))
end


local function str_int16(int)
    return char(band(rshift(int, 8), 0xff),
                band(int, 0xff))
end


local function str_int32(int)
    -- ngx.say(debug.traceback())
    return char(band(rshift(int, 24), 0xff),
                band(rshift(int, 16), 0xff),
                band(rshift(int, 8), 0xff),
                band(int, 0xff))
end


-- XX int can be cdata: LL or lua number
local function str_int64(int)
    int = int * 1LL

    return char(tonumber(band(rshift(int, 56), 0xff)),
                tonumber(band(rshift(int, 48), 0xff)),
                tonumber(band(rshift(int, 40), 0xff)),
                tonumber(band(rshift(int, 32), 0xff)),
                tonumber(band(rshift(int, 24), 0xff)),
                tonumber(band(rshift(int, 16), 0xff)),
                tonumber(band(rshift(int, 8), 0xff)),
                tonumber(band(int, 0xff)))
end


local function str_uvarint(int)
    local ret = {}
    local offset = 1

    while int >= 0x80 do
        ret[offset] = char(band(int, 0x7f) + 0x80)
        int = floor(int / 0x80)
        offset = offset + 1
    end

    ret[offset] = char(int)

    return concat(ret)
end


local function zigzag32(int)
    return bxor(int * 2, int < 0 and -1 or 0)
end


local function zigzag64(int)
    if int < 0 then
        return (-int * 2) - 1
    end

    return int * 2
end


local function str_varint(int)
    return str_uvarint(zigzag32(int))
end


local function str_varlong(int)
    return str_uvarint(zigzag64(int))
end


function _M.new(self, apikey, correlation_id, client_id, api_version)
    api_version = api_version or API_VERSION_V0
    local len = 8
    local offset = 5
    local req = {
        0,   -- request size: int32
        str_int16(apikey),
        str_int16(api_version),
        str_int32(correlation_id),
    }

    if api_version > API_VERSION_V0  then
        local cid, clen
        if not client_id or #client_id == 0 then
            cid, clen = str_int16(-1), 2
        else
            cid, clen = client_id, #client_id
        end

        req[5] = str_int16(clen)
        req[6] = cid
        len = len + 2 + clen
        offset = offset + 2
    end

    return setmetatable({
        _req = req,
        api_key = apikey,
        api_version = api_version,
        offset = offset,
        len = len,
    }, mt)
end


function _M.int8(self, int)
    local req = self._req
    local offset = self.offset

    req[offset] = str_int8(int)

    self.offset = offset + 1
    self.len = self.len + 1
end


function _M.int16(self, int)
    local req = self._req
    local offset = self.offset

    req[offset] = str_int16(int)

    self.offset = offset + 1
    self.len = self.len + 2
end


function _M.int32(self, int)
    local req = self._req
    local offset = self.offset

    req[offset] = str_int32(int)

    self.offset = offset + 1
    self.len = self.len + 4
end


function _M.int64(self, int)
    local req = self._req
    local offset = self.offset

    req[offset] = str_int64(int)

    self.offset = offset + 1
    self.len = self.len + 8
end


function _M.string(self, str)
    if not str then
        -- -1 mean null
        return self:int16(-1)
    end

    local req = self._req
    local offset = self.offset
    local str_len = #str

    req[offset] = str_int16(str_len)
    req[offset + 1] = str

    self.offset = offset + 2
    self.len = self.len + 2 + str_len
end


function _M.bytes(self, str)
    local req = self._req
    local offset = self.offset
    local str_len = #str

    req[offset] = str_int32(str_len)
    req[offset + 1] = str

    self.offset = offset + 2
    self.len = self.len + 4 + str_len
end


local function message_package(key, msg, message_version)
    local key = key or ""
    local key_len = #key
    local len = #msg

    local req
    local head_len
    if message_version == MESSAGE_VERSION_1 then
        req = {
            -- MagicByte
            str_int8(1),
            -- XX hard code no Compression
            str_int8(0),
            str_int64(ffi.new("int64_t", (ngx_now() * 1000))), -- timestamp
            str_int32(key_len),
            key,
            str_int32(len),
            msg,
        }
        head_len = 22

    else
        req = {
            -- MagicByte
            str_int8(0),
            -- XX hard code no Compression
            str_int8(0),
            str_int32(key_len),
            key,
            str_int32(len),
            msg,
        }
        head_len = 14
    end

    local str = concat(req)
    return crc32(str), str, key_len + len + head_len
end


local function record_package(key, msg, offset_delta)
    key = key or ""

    local body = {
        str_int8(0),                     -- attributes
        str_varlong(0),                  -- timestampDelta
        str_varint(offset_delta),        -- offsetDelta
        str_varint(#key),
        key,
        str_varint(#msg),
        msg,
        str_varint(0),                   -- headers count
    }

    local body_str = concat(body)

    return str_varint(#body_str) .. body_str
end


local function record_batch_package(messages, index)
    local record_num = index / 2
    local timestamp = ffi.new("int64_t", ngx_now() * 1000)
    local records = {}

    for i = 1, index, 2 do
        local record = record_package(messages[i], messages[i + 1], (i - 1) / 2)
        records[(i + 1) / 2] = record
    end

    local records_str = concat(records)
    local crc_content = concat({
        str_int16(0),                    -- attributes: no compression, CreateTime
        str_int32(record_num - 1),       -- lastOffsetDelta
        str_int64(timestamp),            -- baseTimestamp
        str_int64(timestamp),            -- maxTimestamp
        str_int64(-1),                   -- producerId: no idempotence
        str_int16(-1),                   -- producerEpoch
        str_int32(-1),                   -- baseSequence
        str_int32(record_num),
        records_str,
    })

    local batch_len = 4 + 1 + 4 + #crc_content

    return concat({
        str_int64(0),                    -- baseOffset
        str_int32(batch_len),
        str_int32(-1),                   -- partitionLeaderEpoch
        str_int8(MESSAGE_VERSION_2),     -- magic
        str_int32(crc32c(crc_content)),
        crc_content,
    }), 12 + batch_len
end


function _M.message_set(self, messages, index)
    local req = self._req
    local off = self.offset
    local msg_set_size = 0
    local index = index or #messages

    if self.api_key == _M.ProduceRequest and self.api_version >= API_VERSION_V3 then
        local str, len = record_batch_package(messages, index)

        req[self.offset] = str_int32(len) -- Records length
        req[self.offset + 1] = str

        self.offset = self.offset + 2
        self.len = self.len + 4 + len

        return
    end

    local message_version = MESSAGE_VERSION_0
    if self.api_key == _M.ProduceRequest and self.api_version == API_VERSION_V2 then
        message_version = MESSAGE_VERSION_1
    end

    for i = 1, index, 2 do
        local crc32, str, msg_len = message_package(messages[i], messages[i + 1], message_version)

        req[off + 1] = str_int64(0) -- offset
        req[off + 2] = str_int32(msg_len) -- include the crc32 length

        req[off + 3] = str_int32(crc32)
        req[off + 4] = str

        off = off + 4
        msg_set_size = msg_set_size + msg_len + 12
    end

    req[self.offset] = str_int32(msg_set_size) -- MessageSetSize

    self.offset = off + 1
    self.len = self.len + 4 + msg_set_size
end


function _M.package(self)
    local req = self._req
    req[1] = str_int32(self.len)

    return req
end


return _M

-- Constants for UTXO handling
local UTXO_HASH_SIZE = 32
local SPENDING_DATA_SIZE = 36
local FULL_UTXO_SIZE = UTXO_HASH_SIZE + SPENDING_DATA_SIZE
-- Each output's spend height is 4 little-endian bytes in the spendHeights bin (see setSpendHeight).
local SPEND_HEIGHT_SIZE = 4
local FROZEN_BYTE = 255

-- Bin name constants
local BIN_BLOCK_HEIGHTS = "blockHeights"
local BIN_BLOCK_IDS = "blockIDs"
local BIN_CONFLICTING = "conflicting"
local BIN_DELETE_AT_HEIGHT = "deleteAtHeight"
local BIN_DAH_VERSION = "dahVer"
local BIN_EXTERNAL = "external"
local BIN_UNMINED_SINCE = "unminedSince"
local BIN_PRESERVE_UNTIL = "preserveUntil"
local BIN_REASSIGNMENTS = "reassignments"
local BIN_RECORD_UTXOS = "recordUtxos"
local BIN_SPENDING_HEIGHT = "spendingHeight"
local BIN_SPENT_EXTRA_RECS = "spentExtraRecs"
local BIN_SPENT_UTXOS = "spentUtxos"
local BIN_SUBTREE_IDXS = "subtreeIdxs"
local BIN_TOTAL_EXTRA_RECS = "totalExtraRecs"
local BIN_LOCKED = "locked"
local BIN_CREATING = "creating"
local BIN_UTXOS = "utxos"
local BIN_UTXO_SPENDABLE_IN = "utxoSpendableIn"
local BIN_LAST_SPENT_STATE = "lastSpentState"  -- Tracks last signaled state: "ALLSPENT" or "NOTALLSPENT"
local BIN_DELETED_CHILDREN = "deletedChildren"  -- Tracks which child transactions have already been deleted
local BIN_SPEND_HEIGHTS = "spendHeights"  -- 4 little-endian bytes per output: the block height of its spend
local BIN_SPEND_LANE_POS = "spendLanePos"  -- 8 little-endian bytes per output: the lane position of its spender
local BIN_LANE_POS = "lanePos"  -- the transaction's own lane position, an integer; on the master, and on a page record its create finished

-- Status constants
local STATUS_OK = "OK"
local STATUS_ERROR = "ERROR"

-- Error code constants
local ERROR_CODE_TX_NOT_FOUND = "TX_NOT_FOUND"
local ERROR_CODE_CONFLICTING = "CONFLICTING"
local ERROR_CODE_LOCKED = "LOCKED"
local ERROR_CODE_CREATING = "CREATING"
local ERROR_CODE_FROZEN = "FROZEN"
local ERROR_CODE_ALREADY_FROZEN = "ALREADY_FROZEN"
local ERROR_CODE_FROZEN_UNTIL = "FROZEN_UNTIL"
local ERROR_CODE_COINBASE_IMMATURE = "COINBASE_IMMATURE"
local ERROR_CODE_SPENT = "SPENT"
local ERROR_CODE_INVALID_SPEND = "INVALID_SPEND"
local ERROR_CODE_UTXOS_NOT_FOUND = "UTXOS_NOT_FOUND"
local ERROR_CODE_UTXO_NOT_FOUND = "UTXO_NOT_FOUND"
local ERROR_CODE_UTXO_INVALID_SIZE = "UTXO_INVALID_SIZE"
local ERROR_CODE_UTXO_HASH_MISMATCH = "UTXO_HASH_MISMATCH"
local ERROR_CODE_UTXO_NOT_FROZEN = "UTXO_NOT_FROZEN"
local ERROR_CODE_INVALID_PARAMETER = "INVALID_PARAMETER"

-- Message constants
local MSG_CONFLICTING = "TX is conflicting"
local MSG_LOCKED = "TX is locked and cannot be spent"
local MSG_CREATING = "TX is being created and cannot be spent yet"
local MSG_FROZEN = "UTXO is frozen"
local MSG_ALREADY_FROZEN = "UTXO is already frozen"
local MSG_FROZEN_UNTIL = "UTXO is not spendable until block "
local MSG_COINBASE_IMMATURE = "Coinbase UTXO can only be spent when it matures"
local MSG_SPENT = "Already spent by "
local MSG_INVALID_SPEND = "Invalid spend"

local SIGNAL_ALL_SPENT = "ALLSPENT"
local SIGNAL_NOT_ALL_SPENT = "NOTALLSPENT"
local SIGNAL_DELETE_AT_HEIGHT_SET = "DAHSET"
local SIGNAL_DELETE_AT_HEIGHT_UNSET = "DAHUNSET"
local SIGNAL_PRESERVE = "PRESERVE"

-- Error message constants
local ERR_TX_NOT_FOUND = "TX not found"
local ERR_UTXOS_NOT_FOUND = "UTXOs list not found"
local ERR_UTXO_NOT_FOUND = "UTXO not found for offset "
local ERR_UTXO_INVALID_SIZE = "UTXO has an invalid size"
local ERR_UTXO_HASH_MISMATCH = "Output utxohash mismatch"
local ERR_UTXO_NOT_FROZEN = "UTXO is not frozen"
local ERR_UTXO_IS_FROZEN = "UTXO is frozen"
local ERR_SPENT_EXTRA_RECS_NEGATIVE = "spentExtraRecs cannot be negative"
local ERR_SPENT_EXTRA_RECS_EXCEED = "spentExtraRecs cannot be greater than totalExtraRecs"
local ERR_TOTAL_EXTRA_RECS = "totalExtraRecs not found in record. Possible non-master record?"

-- Response field name constants
local FIELD_STATUS = "status"
local FIELD_ERROR_CODE = "errorCode"
local FIELD_MESSAGE = "message"
local FIELD_SIGNAL = "signal"
local FIELD_BLOCK_IDS = "blockIDs"
local FIELD_ERRORS = "errors"
local FIELD_CHILD_COUNT = "childCount"
local FIELD_DELETE_AT_HEIGHT = "deleteAtHeight"
local FIELD_DAH_VERSION = "dahVer"
local FIELD_CONFLICTING = "conflicting"
local FIELD_SPENDING_DATA = "spendingData"
local FIELD_KEPT = "kept"                 -- unspend: the spend was recorded below keepBelowHeight and stays
local FIELD_IDEMPOTENT = "idempotent"      -- spend: indexes whose utxo already recorded exactly this spend (nothing written)
local FIELD_IDEMPOTENT_HEIGHTS = "idempotentHeights" -- spend: index -> block height recorded with that spend; absent for an entry written without one
local FIELD_LANE_POS = "lanePos"            -- spend and setMined: the record's own lane position; see reportLanePos and setMined
local FIELD_IDEMPOTENT_LANE_POS = "idempotentLanePos" -- spend: index -> the spender position the slot holds, for a repeat that carried one; see getSlotLanePos

-- Assigns the record's deleteAtHeight and bumps the master's version. Every writer of the bin
-- goes through here so the version orders the writes; a nil height clears the bin. A pagination
-- record carries the version its master reported and never counts its own.
local function assignDeleteAtHeight(rec, height)
    rec[BIN_DELETE_AT_HEIGHT] = height

    if rec[BIN_TOTAL_EXTRA_RECS] ~= nil then
        rec[BIN_DAH_VERSION] = (rec[BIN_DAH_VERSION] or 0) + 1
    end
end

-- Reports the master's deleteAtHeight version so the caller can order its page writes.
local function reportDAHVersion(response, rec)
    response[FIELD_DAH_VERSION] = rec[BIN_DAH_VERSION] or 0
end
-- local FIELD_DEBUG = "debug"

-- Helper functions
local bytes_size = bytes.size
local bytes_get_int64_le = bytes.get_int64_le
local bytes_set_int64_le = bytes.set_int64_le
local bytes_get_bytes = bytes.get_bytes
local string_format = string.format
local table_concat = table.concat
local list_append = list.append
local list_iterator = list.iterator

-- Pre-computed hex lookup table for fast byte-to-hex conversion
-- Eliminates repeated string_format() calls in hot paths
local HEX_LOOKUP = {}
for i = 0, 255 do
    HEX_LOOKUP[i] = string_format("%02x", i)
end

-- Function to get error with stack trace
local function errorWithTrace(msg)
    return msg .. "\n" .. debug.traceback()
end

-- Function to compare two byte arrays for equality
local function bytes_equal(a, b)
    local size_a = bytes_size(a)
    if size_a ~= bytes_size(b) then
        return false
    end

    for i = 1, size_a do
        if a[i] ~= b[i] then
            return false
        end
    end

    return true
end

-- Function to convert a byte array to a hexadecimal string
local function spendingDataBytesToHex(b)
    -- Build hex string using table for efficient concatenation (36 bytes: 32 txid + 4 vin)
    local t = {}

    -- The first 32 bytes are the txID (reversed)
    for i = 32, 1, -1 do
        t[#t+1] = HEX_LOOKUP[b[i]]
    end

    -- The next 4 bytes are the vin in little-endian
    for i = 33, 36 do
        t[#t+1] = HEX_LOOKUP[b[i]]
    end

    -- Single concatenation at the end (O(n) instead of O(n^2))
    return table_concat(t)
end

-- Function to convert a spending byte array to a reverse tx hexadecimal string
local function spendingDataBytesToTxHex(b)
    -- Build hex string using table for efficient concatenation (32 bytes)
    local t = {}

    -- The first 32 bytes are the txID (reversed)
    for i = 32, 1, -1 do
        t[#t+1] = HEX_LOOKUP[b[i]]
    end

    -- Single concatenation at the end (O(n) instead of O(n^2))
    return table_concat(t)
end

-- Creates a new UTXO with spending data
local function createUTXOWithSpendingData(utxoHash, spendingData)
    local newUtxo

    if spendingData == nil then
        newUtxo = bytes(UTXO_HASH_SIZE)
    else
        newUtxo = bytes(FULL_UTXO_SIZE)
    end

    -- Copy utxoHash
    for i = 1, UTXO_HASH_SIZE do
        newUtxo[i] = utxoHash[i]
    end

    if spendingData == nil then
        return newUtxo
    end

    -- Copy spendingTxID
    for i = 1, SPENDING_DATA_SIZE do
        newUtxo[UTXO_HASH_SIZE + i] = spendingData[i]
    end

    return newUtxo
end

-- The spend heights live in their own bin, not in the utxos entry, so a utxos entry keeps the
-- 32-byte (unspent) and 68-byte (spent or frozen) sizes every older teranode.lua reads. An older
-- package ignores the bin, so during a rolling upgrade or after a downgrade it still reads every
-- spent output as spent.
--
-- The bin is a byte string with 4 little-endian bytes per output, in output order: the height of
-- output 3's spend is bytes 13 to 16 (1-based). It grows on demand to cover the output being
-- spent and is never shrunk. Zero means no height was recorded: an output spent by an older
-- package, or not spent. No real spend is made at height 0, because the genesis coinbase is
-- unspendable and the mempool spends at the tip plus one. Unspend zeroes the output's 4 bytes:
-- an older package's spend writes no height, so a height left behind would be read as that
-- later spend's and could make a young match look like history.

-- Returns the height recorded for the output at offset (0-based), or nil if none is.
local function getSpendHeight(heights, offset)
    if heights == nil then
        return nil
    end

    local base = offset * SPEND_HEIGHT_SIZE

    if bytes_size(heights) < base + SPEND_HEIGHT_SIZE then
        return nil
    end

    local height = heights[base + 1]
        + heights[base + 2] * 256
        + heights[base + 3] * 65536
        + heights[base + 4] * 16777216

    if height == 0 then
        return nil
    end

    return height
end

-- Zeroes the height recorded for the output at offset (0-based). Returns the bin to write back,
-- or nil when it does not cover the output, so there is nothing to clear.
local function clearSpendHeight(heights, offset)
    if heights == nil then
        return nil
    end

    local base = offset * SPEND_HEIGHT_SIZE

    if bytes_size(heights) < base + SPEND_HEIGHT_SIZE then
        return nil
    end

    for i = 1, SPEND_HEIGHT_SIZE do
        heights[base + i] = 0
    end

    return heights
end

-- Records height for the output at offset (0-based) and returns the bin to write back, which is
-- a new, longer byte string when heights did not yet cover the output.
local function setSpendHeight(heights, offset, height)
    local base = offset * SPEND_HEIGHT_SIZE
    local needed = base + SPEND_HEIGHT_SIZE
    local size = 0

    if heights ~= nil then
        size = bytes_size(heights)
    end

    if size < needed then
        local grown = bytes(needed)

        for i = 1, size do
            grown[i] = heights[i]
        end

        for i = size + 1, needed do
            grown[i] = 0
        end

        heights = grown
    end

    local h = height
    for i = 1, SPEND_HEIGHT_SIZE do
        heights[base + i] = h % 256
        h = (h - h % 256) / 256
    end

    return heights
end

-- Lane positions in the slot (util/lane in teranode). The spendLanePos bin holds 8 little-endian
-- bytes per output, in output order: the lane position of the transaction that spent output offset
-- is bytes offset*8 to offset*8+7, the packed position bit for bit. A spend writes it only when its
-- item carries a non-zero lanePos, which teranode sends only with utxostore_laneMigration at shadow,
-- so with lane positions off no record gains the bin. It grows with zeros to cover the output being
-- spent and is never shrunk. Zero means no position. A spend repeated by the same spender writes
-- nothing, so a stored position never changes. Unspend zeroes the output's 8 bytes.
local SLOT_LANE_POS_SIZE = 8

-- Records position for the output at offset (0-based) and returns the bin to write back, which is
-- a new, longer byte string when lanes did not yet cover the output.
local function setSlotLanePos(lanes, offset, position)
    local base = offset * SLOT_LANE_POS_SIZE
    local needed = base + SLOT_LANE_POS_SIZE
    local size = 0

    if lanes ~= nil then
        size = bytes_size(lanes)
    end

    if size < needed then
        local grown = bytes(needed)

        for i = 1, size do
            grown[i] = lanes[i]
        end

        for i = size + 1, needed do
            grown[i] = 0
        end

        lanes = grown
    end

    bytes_set_int64_le(lanes, base + 1, position)

    return lanes
end

-- The spender position the slot holds for the output at offset (0-based), 0 when it holds none.
-- A spend repeated by the same spender writes nothing, so its reply names what the slot holds
-- (FIELD_IDEMPOTENT_LANE_POS): when two validators spent one transaction's inputs with different
-- proposed positions, teranode adopts the first input's and rewrites the others.
local function getSlotLanePos(lanes, offset)
    if lanes == nil then
        return 0
    end

    local base = offset * SLOT_LANE_POS_SIZE

    if bytes_size(lanes) < base + SLOT_LANE_POS_SIZE then
        return 0
    end

    return bytes_get_int64_le(lanes, base + 1)
end

-- Zeroes the position recorded for the output at offset (0-based). Returns the bin to write back,
-- or nil when the bin does not cover the output, so there is nothing to clear.
local function clearSlotLanePos(lanes, offset)
    if lanes == nil then
        return nil
    end

    local base = offset * SLOT_LANE_POS_SIZE

    if bytes_size(lanes) < base + SLOT_LANE_POS_SIZE or bytes_get_int64_le(lanes, base + 1) == 0 then
        return nil
    end

    bytes_set_int64_le(lanes, base + 1, 0)

    return lanes
end

--- Retrieves and validates a UTXO and its spending data
-- @param rec table The record containing UTXOs
-- @param offset number The offset into the UTXO array (0-based, will be adjusted for Lua)
-- @param expectedHash string The expected hash to validate against, or nil to skip the comparison.
--        Only an outpoint-only spend or its unspend passes nil (see skipUtxoHash in spendMulti).
-- @return string|nil utxo The specific UTXO if found
-- @return string|nil spendingData The spending data if present
-- @return table|nil errorInfo A map containing errorCode and message if an error occurs
local function getUTXOAndSpendingData(utxos, offset, expectedHash)
    -- assert(utxos ~= nil, "utxos must be non-nil") -- Removed for performance, caller ensures
    -- assert(type(offset) == "number" and offset >= 0, "offset must be a non-negative number")
    -- assert(expectedHash, "expectedHash is required")
    -- assert(bytes_size(expectedHash) == UTXO_HASH_SIZE, "expectedHash must be " .. UTXO_HASH_SIZE .. " bytes long")

    local utxo = utxos[offset + 1] -- Lua arrays are 1-based
    if utxo == nil then
        local response = map()

        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXO_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_UTXO_NOT_FOUND

        return nil, nil, response
    end

    -- Inline hash comparison to avoid allocation of existingHash
    if expectedHash ~= nil then
        for i = 1, UTXO_HASH_SIZE do
            if utxo[i] ~= expectedHash[i] then
                local response = map()

                response[FIELD_STATUS] = STATUS_ERROR
                response[FIELD_ERROR_CODE] = ERROR_CODE_UTXO_HASH_MISMATCH
                response[FIELD_MESSAGE] = ERR_UTXO_HASH_MISMATCH

                return nil, nil, response
            end
        end
    end

    local spendingData = nil

    if bytes_size(utxo) == FULL_UTXO_SIZE then
        spendingData = bytes_get_bytes(utxo, UTXO_HASH_SIZE + 1, SPENDING_DATA_SIZE)
    end

    return utxo, spendingData, nil
end

-- Function to check if a spending data indicates a frozen UTXO
local function isFrozen(spendingData)
    if spendingData == nil then
        return false
    end

    for i = 1, SPENDING_DATA_SIZE do
        if spendingData[i] ~= FROZEN_BYTE then
            return false
        end
    end

    return true
end

-- The first argument is the record to update. This is passed to the UDF by aerospike based on the Key that the UDF is getting executed on
-- offset number - the offset in the utxos list (vout % utxoBatchSize)
-- utxoHash []byte - 32 byte little-endian hash of the UTXO
-- spendingData []byte - 36 byte little-endian hash of the spending data
-- currentBlockHeight number - the current block height
-- blockHeightRetention number - the retention period for the UTXO record
--                           _
--  ___ _ __   ___ _ __   __| |
-- / __| '_ \ / _ \ '_ \ / _` |
-- \__ \ |_) |  __/ | | | (_| |
-- |___/ .__/ \___|_| |_|\__,_|
--     |_|
--
-- Lane positions in the reply (util/lane in teranode). A spend reply carries the spent record's own
-- lane position, the lanePos bin, so the spender can store a copy of it without reading the record,
-- or 0 when the record has no such bin, so the spender learns the record holds none. It is sent only
-- when a spend item of the call carries a non-zero lanePos, which teranode sends only with
-- utxostore_laneMigration at shadow, so with lane positions off the reply is exactly as before. It
-- goes on every reply after the record was found, errors included. A page record can hold no
-- lanePos while its master holds one, so a 0 from a page says nothing about the transaction.
local function reportLanePos(response, rec, spends)
    local lanePos = rec[BIN_LANE_POS]
    if lanePos == nil then
        lanePos = 0
    end

    for i = 1, #spends do
        local spenderPos = spends[i]['lanePos']
        if spenderPos ~= nil and spenderPos ~= 0 then
            response[FIELD_LANE_POS] = lanePos
            return response
        end
    end

    return response
end

function spend(rec, offset, utxoHash, spendingData, ignoreConflicting, ignoreLocked, currentBlockHeight, blockHeightRetention, lanesDAH)
    -- Create a single spend item for spendMulti
    local spend = map()

    spend['offset'] = offset
    spend['utxoHash'] = utxoHash
    spend['spendingData'] = spendingData
    -- spendMulti keys everything it reports back (errors, idempotent matches) by
    -- this index, so the single-spend wrapper has to carry one too. Without it
    -- spendMulti appends a nil and the response no longer parses.
    spend['idx'] = 0

    local spends = list()

    list.append(spends, spend)

    -- Just return the result from spendMulti - it already has the correct structure
    return spendMulti(rec, spends, ignoreConflicting, ignoreLocked, currentBlockHeight, blockHeightRetention, lanesDAH)
end

--                           _ __  __       _ _   _
--  ___ _ __   ___ _ __   __| |  \/  |_   _| | |_(_)
-- / __| '_ \ / _ \ '_ \ / _` | |\/| | | | | | __| |
-- \__ \ |_) |  __/ | | | (_| | |  | | |_| | | |_| |
-- |___/ .__/ \___|_| |_|\__,_|_|  |_|\__,_|_|\__|_|
--     |_|
--
function spendMulti(rec, spends, ignoreConflicting, ignoreLocked, currentBlockHeight, blockHeightRetention, lanesDAH)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    -- Check creating flag - blocks spending during multi-record transaction creation
    -- Explicitly check for true since nil/absent means not creating
    if rec[BIN_CREATING] == true then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_CREATING
        response[FIELD_MESSAGE] = MSG_CREATING

        return reportLanePos(response, rec, spends)
    end

    if not ignoreConflicting then
        if rec[BIN_CONFLICTING] then
            response[FIELD_STATUS] = STATUS_ERROR
            response[FIELD_ERROR_CODE] = ERROR_CODE_CONFLICTING
            response[FIELD_MESSAGE] = MSG_CONFLICTING

            return reportLanePos(response, rec, spends)
        end
    end

    if not ignoreLocked then
        if rec[BIN_LOCKED] then
            response[FIELD_STATUS] = STATUS_ERROR
            response[FIELD_ERROR_CODE] = ERROR_CODE_LOCKED
            response[FIELD_MESSAGE] = MSG_LOCKED

            return reportLanePos(response, rec, spends)
        end
    end

    local coinbaseSpendingHeight = rec[BIN_SPENDING_HEIGHT]
    if coinbaseSpendingHeight and coinbaseSpendingHeight > 0 and coinbaseSpendingHeight > currentBlockHeight then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_COINBASE_IMMATURE
        response[FIELD_MESSAGE] = MSG_COINBASE_IMMATURE .. ", spendable in block " .. coinbaseSpendingHeight .. " or greater. Current block height is " .. currentBlockHeight

        return reportLanePos(response, rec, spends)
    end

    local utxos = rec[BIN_UTXOS]
    if utxos == nil then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXOS_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_UTXOS_NOT_FOUND

        return reportLanePos(response, rec, spends)
    end

    local blockIDs = rec[BIN_BLOCK_IDS]
    local errors = map()
    -- Indexes whose utxo already recorded exactly this spend. Nothing is written
    -- for them. The caller decides whether a later failure reverses them
    -- (utxo.RollbackSet): the match may be a confirmed, historical spend or an
    -- earlier failed attempt's orphan.
    local idempotent = list()
    -- idx -> the block height recorded with the matched spend; absent for an output that has none.
    -- The caller applies the age rule (utxo.IsHistoricalSpend) to it.
    local idempotentHeights = map()
    -- idx -> the spender position the slot holds, for an idempotent match whose item carried one.
    -- Only a repeat is reported: a fresh spend wrote the position its item carried.
    local idempotentLanes = nil
    local spendHeights = rec[BIN_SPEND_HEIGHTS]
    local spendHeightsChanged = false
    local deletedChildren = rec[BIN_DELETED_CHILDREN]
    local spendableIn = rec[BIN_UTXO_SPENDABLE_IN]
    local spendCount = #spends
    local spentUtxos = rec[BIN_SPENT_UTXOS] or 0
    local slotLanes = nil
    local slotLanesChanged = false

    -- Use direct array indexing instead of iterator for better performance
    for i = 1, spendCount do
        local spend = spends[i]
        local offset = spend['offset']
        local utxoHash = spend['utxoHash']
        local spendingData = spend['spendingData']
        local idx = spend['idx']

        -- An outpoint-only spend (block validation below the hardcoded checkpoint) carries no
        -- real utxo hash, so the comparison is skipped and the entry keeps the hash it holds.
        -- Every other check below still runs. An older package ignores the key and compares
        -- the zero hash the item carries, so it refuses the spend rather than accept it.
        if spend['skipUtxoHash'] == true then
            utxoHash = nil
        end

        -- Get and validate specific UTXO
        local utxo, existingSpendingData, errorInfo = getUTXOAndSpendingData(utxos, offset, utxoHash)
        if errorInfo then
            local error = map()

            error[FIELD_ERROR_CODE] = errorInfo.errorCode
            error[FIELD_MESSAGE] = errorInfo.message

            errors[idx] = error

            goto continue
        end

        if spendableIn then
            local spendableHeight = spendableIn[offset]
            if spendableHeight and spendableHeight > currentBlockHeight then
                local error = map()

                error[FIELD_ERROR_CODE] = ERROR_CODE_FROZEN_UNTIL
                error[FIELD_MESSAGE] = MSG_FROZEN_UNTIL .. spendableHeight

                errors[idx] = error

                goto continue
            end
        end

        -- Handle already spent UTXO
        if existingSpendingData then

            if bytes_equal(existingSpendingData, spendingData) then
                -- Already spent with same data. A marker an older pruner left for
                -- this spender is a replay of a transaction it removed. The pruner
                -- writes no markers now; the caller refuses a replay from the
                -- recorded spend height instead.
                if deletedChildren ~= nil and deletedChildren[spendingDataBytesToTxHex(existingSpendingData)] then
                    local error = map()

                    error[FIELD_ERROR_CODE] = ERROR_CODE_INVALID_SPEND
                    error[FIELD_MESSAGE] = MSG_INVALID_SPEND
                    error[FIELD_SPENDING_DATA] = spendingDataBytesToHex(existingSpendingData)

                    errors[idx] = error

                    goto continue
                end

                list.append(idempotent, idx)

                local existingSpendHeight = getSpendHeight(spendHeights, offset)
                if existingSpendHeight ~= nil then
                    idempotentHeights[idx] = existingSpendHeight
                end

                local repeatLanePos = spend['lanePos']
                if repeatLanePos ~= nil and repeatLanePos ~= 0 then
                    if idempotentLanes == nil then
                        idempotentLanes = map()
                    end

                    -- This call may already have written the bin for an earlier item.
                    local current = slotLanes
                    if not slotLanesChanged then
                        current = rec[BIN_SPEND_LANE_POS]
                    end

                    idempotentLanes[idx] = getSlotLanePos(current, offset)
                end

                goto continue
            elseif isFrozen(existingSpendingData) then
                local error = map()

                error[FIELD_ERROR_CODE] = ERROR_CODE_FROZEN
                error[FIELD_MESSAGE] = MSG_FROZEN

                errors[idx] = error

                goto continue
            else
                local error = map()

                error[FIELD_ERROR_CODE] = ERROR_CODE_SPENT
                error[FIELD_MESSAGE] = MSG_SPENT
                error[FIELD_SPENDING_DATA] = spendingDataBytesToHex(existingSpendingData)

                errors[idx] = error

                goto continue
            end
        end

        -- Create new UTXO with spending data. The stored hash is the one the comparison above
        -- matched, or the only one there is when it was skipped.
        local newUtxo = createUTXOWithSpendingData(utxo, spendingData)

        -- Update the record
        utxos[offset + 1] = newUtxo -- NB - lua arrays are 1-based!!!!
        spentUtxos = spentUtxos + 1
        spendHeights = setSpendHeight(spendHeights, offset, currentBlockHeight)
        spendHeightsChanged = true

        -- The spender's lane position, only when the spend carries one.
        local lanePos = spend['lanePos']
        if lanePos ~= nil and lanePos ~= 0 then
            if not slotLanesChanged then
                slotLanes = rec[BIN_SPEND_LANE_POS]
            end

            slotLanes = setSlotLanePos(slotLanes, offset, lanePos)
            slotLanesChanged = true
        end

        ::continue::
    end

    -- Update the record with the new values
    rec[BIN_UTXOS] = utxos
    rec[BIN_SPENT_UTXOS] = spentUtxos

    if spendHeightsChanged then
        rec[BIN_SPEND_HEIGHTS] = spendHeights
    end

    if slotLanesChanged then
        rec[BIN_SPEND_LANE_POS] = slotLanes
    end

    local signal, childCount, conflicting = setDeleteAtHeight(rec, currentBlockHeight, blockHeightRetention, lanesDAH)

    aerospike:update(rec)

    -- Build response
    if map.size(errors) > 0 then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERRORS] = errors
    else
        response[FIELD_STATUS] = STATUS_OK
    end

    if list.size(idempotent) > 0 then
        response[FIELD_IDEMPOTENT] = idempotent

        if map.size(idempotentHeights) > 0 then
            response[FIELD_IDEMPOTENT_HEIGHTS] = idempotentHeights
        end

        if idempotentLanes ~= nil then
            response[FIELD_IDEMPOTENT_LANE_POS] = idempotentLanes
        end
    end

    if blockIDs then
        response[FIELD_BLOCK_IDS] = blockIDs
    end

    if signal and signal ~= "" then
        response[FIELD_SIGNAL] = signal
        if signal == SIGNAL_DELETE_AT_HEIGHT_SET then
            response[FIELD_DELETE_AT_HEIGHT] = rec[BIN_DELETE_AT_HEIGHT]
        end
        if signal == SIGNAL_DELETE_AT_HEIGHT_SET or signal == SIGNAL_DELETE_AT_HEIGHT_UNSET then
            reportDAHVersion(response, rec)
        end
        if conflicting then
            response[FIELD_CONFLICTING] = true
        end
        if childCount then
            response[FIELD_CHILD_COUNT] = childCount
        end
    end

    return reportLanePos(response, rec, spends)
end

-- Reports a paginated master's page state and deleteAtHeight version so the caller can bring
-- its pages in line with the master on the retry of a call whose page write failed.
local function reportPageState(response, rec)
    local totalExtraRecs = rec[BIN_TOTAL_EXTRA_RECS]
    if totalExtraRecs and totalExtraRecs > 0 then
        response[FIELD_CHILD_COUNT] = totalExtraRecs
        if rec[BIN_DELETE_AT_HEIGHT] then
            response[FIELD_DELETE_AT_HEIGHT] = rec[BIN_DELETE_AT_HEIGHT]
        end
        reportDAHVersion(response, rec)
    end
end

-- The first argument is the record to update. This is passed to the UDF by aerospike based on the Key that the UDF is getting executed on
-- offset number - the offset in the utxos list (vout % utxoBatchSize)
-- utxoHash []byte - 32 byte little-endian hash of the UTXO
-- expectedSpendingData []byte - 36 byte spending data the caller expects to be currently stored.
--                               This is mandatory — the Go caller guards nil before invoking
--                               the UDF — and is checked against the stored value to prove the
--                               caller owns the spend it's clearing.
-- currentBlockHeight number - the current block height
-- blockHeightRetention number - the retention period for the UTXO record
-- keepBelowHeight number - optional. When the spend being cleared has a recorded height below it,
--                          the spend stays and the response carries kept = true. A spend with no
--                          recorded height is cleared. Absent, the function behaves as without it.
--           ____                       _
--  _   _ _ __ / ___| _ __   ___ _ __   __| |
-- | | | | '_ \\___ \| '_ \ / _ \ '_ \ / _` |
-- | |_| | | | |___) | |_) |  __/ | | | (_| |
--  \__,_|_| |_|____/| .__/ \___|_| |_|\__,_|
--                   |_|
--
-- skipUtxoHash, when true, reverses an outpoint-only spend, which recorded no real utxo hash: the
-- hash comparison is skipped and the entry keeps the hash it holds. The ownership check still runs.
--
-- lanesDAH, true at utxostore_laneMigration lanes, follows keepBelowHeight: see setDeleteAtHeight.
function unspend(rec, offset, utxoHash, expectedSpendingData, currentBlockHeight, blockHeightRetention, skipUtxoHash, keepBelowHeight, lanesDAH)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    local utxos = rec[BIN_UTXOS]
    if utxos == nil then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXOS_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_UTXOS_NOT_FOUND

        return response
    end

    local expectedHash = utxoHash
    if skipUtxoHash == true then
        expectedHash = nil
    end

    local utxo, existingSpendingData, errorInfo = getUTXOAndSpendingData(utxos, offset, expectedHash)
    if errorInfo then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = errorInfo.errorCode
        response[FIELD_MESSAGE] = errorInfo.message

        return response
    end

    -- Ownership check: only clear spending_data when the caller owns the current spend.
    -- Idempotent semantics: the safety guarantee is "never wipe a spend we don't own",
    -- not "error on every no-op". Callers like ProcessConflicting build affectedParentSpends
    -- from the loser's inputs, but the parent's stored spending_data may be nil (loser
    -- never actually spent) or belong to the winner (in which case we MUST NOT clear).
    -- In either no-op case we still fall through to setDeleteAtHeight + update so any
    -- DAH housekeeping stays consistent with the actual record state.
    local callerOwnsSpend = existingSpendingData ~= nil
        and bytes_equal(existingSpendingData, expectedSpendingData)

    if callerOwnsSpend and isFrozen(existingSpendingData) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_FROZEN
        response[FIELD_MESSAGE] = ERR_UTXO_IS_FROZEN

        return response
    end

    -- A spend recorded below keepBelowHeight stays. The caller reverses the spends of a record it
    -- created at that height, and a spend recorded earlier than the record is not its own.
    if callerOwnsSpend and keepBelowHeight ~= nil then
        local recordedHeight = getSpendHeight(rec[BIN_SPEND_HEIGHTS], offset)

        if recordedHeight ~= nil and recordedHeight < keepBelowHeight then
            callerOwnsSpend = false
            response[FIELD_KEPT] = true
        end
    end

    if callerOwnsSpend then
        local newUtxo = createUTXOWithSpendingData(utxo, nil)

        -- Update the record
        utxos[offset + 1] = newUtxo -- NB - lua arrays are 1-based!!!!
        rec[BIN_UTXOS] = utxos

        local spentUtxos = rec[BIN_SPENT_UTXOS]
        rec[BIN_SPENT_UTXOS] = spentUtxos - 1

        local clearedHeights = clearSpendHeight(rec[BIN_SPEND_HEIGHTS], offset)
        if clearedHeights ~= nil then
            rec[BIN_SPEND_HEIGHTS] = clearedHeights
        end

        -- The spender's lane position goes with its spend.
        local clearedLanes = clearSlotLanePos(rec[BIN_SPEND_LANE_POS], offset)
        if clearedLanes ~= nil then
            rec[BIN_SPEND_LANE_POS] = clearedLanes
        end
    end

    local signal, childCount, conflicting = setDeleteAtHeight(rec, currentBlockHeight, blockHeightRetention, lanesDAH)

    aerospike:update(rec)

    response[FIELD_STATUS] = STATUS_OK
    if signal and signal ~= "" then
        response[FIELD_SIGNAL] = signal
        if signal == SIGNAL_DELETE_AT_HEIGHT_SET then
            response[FIELD_DELETE_AT_HEIGHT] = rec[BIN_DELETE_AT_HEIGHT]
        end
        if signal == SIGNAL_DELETE_AT_HEIGHT_SET or signal == SIGNAL_DELETE_AT_HEIGHT_UNSET then
            reportDAHVersion(response, rec)
        end
        if conflicting then
            response[FIELD_CONFLICTING] = true
        end
        if childCount then
            response[FIELD_CHILD_COUNT] = childCount
        end
    end

    reportPageState(response, rec)

    return response
end

-- Lane positions in the setMined reply (util/lane in teranode). laneReply is a bit mask teranode
-- sends only with utxostore_laneMigration at shadow, and never with unsetMined; without it the
-- reply is exactly as before. Bit 0 (1) asks for the record's own lane position: lanePos, the
-- lanePos bin, or 0 when the record has none, so block validation can check the block's rows hold
-- exactly its members' positions. Bit 1 (2) is reserved for the record's copy of its parents'
-- positions and is not answered yet. A server that predates laneReply ignores it and sends no
-- lanePos, which teranode counts as a route that cannot say.
local LANE_REPLY_OWN = 1

function setMined(rec, blockID, blockHeight, subtreeIdx, currentBlockHeight, blockHeightRetention, onLongestChain, unsetMined, laneReply)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    -- Check if the bin exists; if not, initialize it as an empty list
    if rec[BIN_BLOCK_IDS] == nil then
        rec[BIN_BLOCK_IDS] = list()
    end
    if rec[BIN_BLOCK_HEIGHTS] == nil then
        rec[BIN_BLOCK_HEIGHTS] = list()
    end
    if rec[BIN_SUBTREE_IDXS] == nil then
        rec[BIN_SUBTREE_IDXS] = list()
    end

    local blocks = rec[BIN_BLOCK_IDS]
    local heights = rec[BIN_BLOCK_HEIGHTS]
    local subtreeIdxs = rec[BIN_SUBTREE_IDXS]

    if unsetMined then
        -- Remove the block id and height/subtreeIdx at the same index from the bin if it exists, the block was invalidated
        -- Cache block count to avoid recalculation
        local blockCount = #blocks
        local foundIdx = nil

        for i = 1, blockCount do
            if blocks[i] == blockID then
                foundIdx = i
                break
            end
        end

        -- Use list.remove() instead of rebuilding arrays for better performance
        if foundIdx then
            list.remove(blocks, foundIdx)
            list.remove(heights, foundIdx)
            list.remove(subtreeIdxs, foundIdx)

            rec[BIN_BLOCK_IDS] = blocks
            rec[BIN_BLOCK_HEIGHTS] = heights
            rec[BIN_SUBTREE_IDXS] = subtreeIdxs
        end
    else
        -- Append the value to the list in the specified bin if it doesn't already exist
        -- Cache block count to avoid recalculation
        local blockCount = #blocks
        local blockExists = false

        for i = 1, blockCount do
            if blocks[i] == blockID then
                blockExists = true
                break
            end
        end

        if not blockExists then
            blocks[blockCount + 1] = blockID
            rec[BIN_BLOCK_IDS] = blocks

            heights[#heights + 1] = blockHeight
            rec[BIN_BLOCK_HEIGHTS] = heights

            subtreeIdxs[#subtreeIdxs + 1] = subtreeIdx
            rec[BIN_SUBTREE_IDXS] = subtreeIdxs
        end
    end

    -- Also add the block ids to the response
    response[FIELD_BLOCK_IDS] = blocks

    -- if we have a block in the record on the longest chain, then it is no longer unmined
    -- Cache block count to avoid recalculation
    local hasBlocks = #blocks > 0
    if hasBlocks then
        if onLongestChain then
            rec[BIN_UNMINED_SINCE] = nil
        end
    elseif rec[BIN_UNMINED_SINCE] == nil then
        -- Mined -> unmined (the last block was removed): stamp only when absent, keeping an
        -- earlier unmined_since. For unsetMined the caller passes a backdated currentBlockHeight
        -- (utxo.BackdatedUnminedSince, issue 1768) so the pruner's parent-preservation scan
        -- picks the tx up on its next cycle.
        rec[BIN_UNMINED_SINCE] = currentBlockHeight
    end

    -- set the record to not be locked again, if it was locked, since if was just mined into a block
    if rec[BIN_LOCKED] then
        rec[BIN_LOCKED] = false
    end

    -- create-first: do NOT clear the creating bin here. Clearing it makes the outputs
    -- spendable, but setMined does not spend the tx's inputs — so a record still creating
    -- at mine time (abandoned mid-flight, or reached here via block-invalidation/UnsetMined
    -- or a flag rollback) would become spendable with its parents' outputs left unspent, the
    -- exact #1214 shape. A properly finalized tx already has the bin absent (FinalizeTransaction
    -- cleared it), and the create-first setMined pre-flight (set_mined.go) rolls a still-creating
    -- record forward before this write. Leaving the bin here keeps the record gated and
    -- discoverable for recovery in every path this write is reached by.

    -- Stamp the DAH relative to the height of the block this tx is mined into
    -- (blockHeight), NOT the caller's cached chain tip (currentBlockHeight). The
    -- cached tip lags behind the block being validated during catchup/sync; using
    -- it stamped the DAH too low and let the pruner delete the record before the
    -- retention window elapsed. currentBlockHeight is still used above for the
    -- unmined_since marker only.
    local signal, childCount, conflicting = setDeleteAtHeight(rec, blockHeight, blockHeightRetention)

    -- Update the record to save changes
    aerospike:update(rec)

    response[FIELD_STATUS] = STATUS_OK
    if signal and signal ~= "" then
        response[FIELD_SIGNAL] = signal
        if signal == SIGNAL_DELETE_AT_HEIGHT_SET then
            response[FIELD_DELETE_AT_HEIGHT] = rec[BIN_DELETE_AT_HEIGHT]
        end
        if signal == SIGNAL_DELETE_AT_HEIGHT_SET or signal == SIGNAL_DELETE_AT_HEIGHT_UNSET then
            reportDAHVersion(response, rec)
        end
        if conflicting then
            response[FIELD_CONFLICTING] = true
        end
        if childCount then
            response[FIELD_CHILD_COUNT] = childCount
        end
    end

    -- #1037: On a mine, always surface the pagination/extra-record count so the
    -- client can clear the `locked` flag on the pagination records too. This UDF
    -- runs on (and can only mutate) the master record, so the lock-clear above
    -- only affects the master. For an external/paginated tx, any pagination
    -- record left locked (e.g. created WithLocked(true) by quick-validate or the
    -- validator 2PC, whose unlock then never ran) would stay locked forever, and
    -- a child spending an output that lives on a pagination record (vout >=
    -- utxoBatchSize) would fail permanently with TX_LOCKED. The client clears the
    -- pagination records using this count.
    --
    -- INVARIANT: this is the SAME value the DAH-signal branch above may already
    -- have written to FIELD_CHILD_COUNT. setDeleteAtHeight returns its childCount
    -- as exactly rec[BIN_TOTAL_EXTRA_RECS] (and only for external records, which
    -- are the ones that have pagination records), so the two are always equal and
    -- this unconditional overwrite is consistent. We overwrite unconditionally
    -- because the DAH signal only fires on a DAH transition, whereas the lock-clear
    -- must happen on every mine. If setDeleteAtHeight's childCount ever stops
    -- meaning totalExtraRecs, THIS overwrite is the source of truth for the
    -- lock-clear and must keep using totalExtraRecs.
    if not unsetMined then
        local totalExtraRecs = rec[BIN_TOTAL_EXTRA_RECS]
        if totalExtraRecs and totalExtraRecs > 0 then
            response[FIELD_CHILD_COUNT] = totalExtraRecs
        end

        -- Report the master's deleteAtHeight and its version on every mine, not only on a DAH
        -- signal. With retention on, the client uses them in its lock-clear write to repair an extra
        -- record whose earlier page write failed (a raise that left a lower height, or a clear that
        -- left one) on a later mine, a repeat of the same block included.
        if rec[BIN_EXTERNAL] then
            reportPageState(response, rec)
        end

        if laneReply ~= nil and laneReply % 2 == LANE_REPLY_OWN then
            local lanePos = rec[BIN_LANE_POS]
            if lanePos == nil then
                lanePos = 0
            end
            response[FIELD_LANE_POS] = lanePos
        end
    end

    return response
end

-- The first argument is the record to update. This is passed to the UDF by aerospike based on the Key that the UDF is getting executed on
-- offset number - the offset in the utxos list (vout % utxoBatchSize)
-- utxoHash []byte - 32 byte little-endian hash of the UTXO
--   __
--  / _|_ __ ___  ___ _______
-- | |_| '__/ _ \/ _ \_  / _ \
-- |  _| | |  __/  __// /  __/
-- |_| |_|  \___|\___/___\___|
function freeze(rec, offset, utxoHash)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    local utxos = rec[BIN_UTXOS]
    if utxos == nil then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXOS_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_UTXOS_NOT_FOUND

        return response
    end

    -- Get and validate specific UTXO
    local utxo, existingSpendingData, errorInfo = getUTXOAndSpendingData(utxos, offset, utxoHash)
    if errorInfo then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = errorInfo.errorCode
        response[FIELD_MESSAGE] = errorInfo.message

        return response
    end

    -- If the utxo has been spent, check if it's already frozen
    if existingSpendingData then
        if isFrozen(existingSpendingData) then
            response[FIELD_STATUS] = STATUS_ERROR
            response[FIELD_ERROR_CODE] = ERROR_CODE_ALREADY_FROZEN
            response[FIELD_MESSAGE] = MSG_ALREADY_FROZEN

            return response
        else
            response[FIELD_STATUS] = STATUS_ERROR
            response[FIELD_ERROR_CODE] = ERROR_CODE_SPENT
            response[FIELD_MESSAGE] = MSG_SPENT
            response[FIELD_SPENDING_DATA] = spendingDataBytesToHex(existingSpendingData)
            return response
        end
    end

    if bytes.size(utxo) ~= UTXO_HASH_SIZE then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXO_INVALID_SIZE
        response[FIELD_MESSAGE] = ERR_UTXO_INVALID_SIZE

        return response
    end

    -- Create frozen UTXO
    local frozenData = bytes(SPENDING_DATA_SIZE)
    for i = 1, SPENDING_DATA_SIZE do
        frozenData[i] = FROZEN_BYTE
    end

    local newUtxo = createUTXOWithSpendingData(utxoHash, frozenData)

    -- Update record
    utxos[offset + 1] = newUtxo
    rec[BIN_UTXOS] = utxos

    aerospike:update(rec)

    response[FIELD_STATUS] = STATUS_OK

    return response
end

-- The first argument is the record to update. This is passed to the UDF by aerospike based on the Key that the UDF is getting executed on
-- offset number - the offset in the utxos list (vout % utxoBatchSize)
-- utxoHash []byte - 32 byte little-endian hash of the UTXO
--               __
--  _   _ _ __  / _|_ __ ___  ___ _______
-- | | | | '_ \| |_| '__/ _ \/ _ \_  / _ \
-- | |_| | | | |  _| | |  __/  __// /  __/
--  \__,_|_| |_|_| |_|  \___|\___/___\___|
function unfreeze(rec, offset, utxoHash)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    local utxos = rec[BIN_UTXOS]
    if utxos == nil then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXOS_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_UTXOS_NOT_FOUND

        return response
    end

    -- Get and validate specific UTXO
    local utxo, existingSpendingData, err = getUTXOAndSpendingData(utxos, offset, utxoHash)
    if err then
        response[FIELD_STATUS] = STATUS_ERROR
        local errorCode = getErrorCodeFromMessage(err)
        if errorCode then
            response[FIELD_ERROR_CODE] = errorCode
        end
        response[FIELD_MESSAGE] = err

        return response
    end

    if bytes.size(utxo) ~= FULL_UTXO_SIZE then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXO_INVALID_SIZE
        response[FIELD_MESSAGE] = ERR_UTXO_INVALID_SIZE

        return response
    end

    -- Proper validation - check if the UTXO exists and is actually frozen
    if not existingSpendingData or not isFrozen(existingSpendingData) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXO_NOT_FROZEN
        response[FIELD_MESSAGE] = ERR_UTXO_NOT_FROZEN

        return response
    end

    -- Update the output utxo to the new utxo
    local newUtxo = createUTXOWithSpendingData(utxoHash, nil)

    -- Update the record
    utxos[offset + 1] = newUtxo -- NB - lua arrays are 1-based!!!!

    rec[BIN_UTXOS] = utxos

    aerospike:update(rec)

    response[FIELD_STATUS] = STATUS_OK

    return response
end

-- The first argument is the record to update. This is passed to the UDF by aerospike based on the Key that the UDF is getting executed on
-- offset number - the offset in the utxos list (vout % utxoBatchSize)
-- utxoHash []byte - 32 byte little-endian hash of the UTXO
-- newUtxoHash []byte - 32 byte little-endian hash of the new UTXO
--                         _
--  _ __ ___  __ _ ___ ___(_) __ _ _ __
-- | '__/ _ \/ _` / __/ __| |/ _` | '_ \
-- | | |  __/ (_| \__ \__ \ | (_| | | | |
-- |_|  \___|\__,_|___/___/_|\__, |_| |_|
--                           |___/
function reassign(rec, offset, utxoHash, newUtxoHash, blockHeight, spendableAfter)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    local utxos = rec[BIN_UTXOS]
    if utxos == nil then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXOS_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_UTXOS_NOT_FOUND

        return response
    end

    -- Get and validate specific UTXO
    local utxo, existingSpendingData, err = getUTXOAndSpendingData(utxos, offset, utxoHash)
    if err then
        response[FIELD_STATUS] = STATUS_ERROR
        local errorCode = getErrorCodeFromMessage(err)
        if errorCode then
            response[FIELD_ERROR_CODE] = errorCode
        end
        response[FIELD_MESSAGE] = err

        return response
    end

    if bytes.size(utxo) ~= FULL_UTXO_SIZE then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXO_INVALID_SIZE
        response[FIELD_MESSAGE] = ERR_UTXO_INVALID_SIZE

        return response
    end

    -- Check if UTXO is frozen (required for reassignment)
    if not existingSpendingData or not isFrozen(existingSpendingData) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_UTXO_NOT_FROZEN
        response[FIELD_MESSAGE] = ERR_UTXO_NOT_FROZEN

        return response
    end

    -- Create new UTXO with new hash
    local newUtxo = createUTXOWithSpendingData(newUtxoHash, nil)

    -- Update record
    utxos[offset + 1] = newUtxo
    rec[BIN_UTXOS] = utxos

    -- Initialize reassignment tracking if needed
    local reassignments = rec[BIN_REASSIGNMENTS]
    if reassignments == nil then
        reassignments = list()
        rec[BIN_REASSIGNMENTS] = reassignments
    end

    local spendableInMap = rec[BIN_UTXO_SPENDABLE_IN]
    if spendableInMap == nil then
        spendableInMap = map()
        rec[BIN_UTXO_SPENDABLE_IN] = spendableInMap
    end

    -- Record reassignment details
    reassignments[#reassignments + 1] = map {
        offset = offset,
        utxoHash = utxoHash,
        newUtxoHash = newUtxoHash,
        blockHeight = blockHeight
    }

    spendableInMap[offset] = blockHeight + spendableAfter

    -- Ensure record is not DAH'd when all UTXOs are spent
    rec[BIN_RECORD_UTXOS] = rec[BIN_RECORD_UTXOS] + 1

    aerospike:update(rec)

    response[FIELD_STATUS] = STATUS_OK

    return response
end

-- Function to set the deleteAtHeight for a record
-- Parameters:
--   rec: table - The record to update
--   currentBlockHeight: number - The current block height
--   blockHeightRetention: number - The number of blocks to retain the record for
--   lanesDAH: boolean - true at utxostore_laneMigration lanes, where the mined write is to stop: a
--     fully spent master takes its delete height with no mined test, and the pruner's lane rule
--     keeps it while it or a spender is unmined, off the main chain or shallow. teranode sends it
--     only at lanes, so at off and shadow, and from a teranode that predates it, the rule is
--     exactly as before. At lanes a conflicting record also takes no delete height, and loses one it
--     has: a later block may mine it, and its children already carry its lane position.
-- Returns:
--   string - A signal indicating the action taken
--   number - The number of extra records, when the signal concerns a paginated master
--   boolean - true when the signal comes from a conflicting record, which is prunable whatever its spent state

--           _   ____       _      _          _   _   _   _      _       _     _
--  ___  ___| |_|  _ \  ___| | ___| |_ ___   / \ | |_| | | | ___(_) __ _| |__ | |_
-- / __|/ _ \ __| | | |/ _ \ |/ _ \ __/ _ \ / _ \| __| |_| |/ _ \ |/ _` | '_ \| __|
-- \__ \  __/ |_| |_| |  __/ |  __/ ||  __// ___ \ |_|  _  |  __/ | (_| | | | | |_
-- |___/\___|\__|____/ \___|_|\___|\__\___/_/   \_\__|_| |_|\___|_|\__, |_| |_|\__|
--                                                                 |___/
function setDeleteAtHeight(rec, currentBlockHeight, blockHeightRetention, lanesDAH)
    if blockHeightRetention == 0 then
        return "", nil
    end

    if rec[BIN_PRESERVE_UNTIL] then
       return "", nil
    end

    -- Check if all the UTXOs are spent and set the deleteAtHeight, but outside lanes only for transactions that have been in at least one block
    local blockIDs = rec[BIN_BLOCK_IDS]
    local totalExtraRecs = rec[BIN_TOTAL_EXTRA_RECS]
    local spentExtraRecs = rec[BIN_SPENT_EXTRA_RECS] or 0  -- Default to 0 if nil
    local existingDeleteAtHeight = rec[BIN_DELETE_AT_HEIGHT]
    local newDeleteHeight = currentBlockHeight + blockHeightRetention

    -- A record that was mined must outlive its highest block by the retention window,
    -- whatever height the caller passes. The caller's height can be the node's cached
    -- tip, which lags the block being processed, and the pruner deletes purely on the
    -- stamp. minedFloor is that lower bound; it only ever raises a stamp.
    local minedFloor = nil
    local heights = rec[BIN_BLOCK_HEIGHTS]
    if heights then
        for i = 1, #heights do
            local f = heights[i] + blockHeightRetention
            if not minedFloor or f > minedFloor then
                minedFloor = f
            end
        end
    end

    if minedFloor and minedFloor > newDeleteHeight then
        newDeleteHeight = minedFloor
    end

    -- A pagination record (no totalExtraRecs bin) only reports its own spent state. Its deleteAtHeight
    -- is written by the caller from the master, so it never takes the conflicting branch below, whatever
    -- conflicting flag it was created with.
    if totalExtraRecs == nil then
        -- Default nil to NOTALLSPENT (initial state when record is created with unspent UTXOs)
        local lastState = rec[BIN_LAST_SPENT_STATE] or SIGNAL_NOT_ALL_SPENT

        local currentState
        -- Determine current state
        if rec[BIN_SPENT_UTXOS] == rec[BIN_RECORD_UTXOS] then
            currentState = SIGNAL_ALL_SPENT
        else
            currentState = SIGNAL_NOT_ALL_SPENT
        end

        -- Only signal if state has changed
        if lastState ~= currentState then
            -- State transition detected, update and signal
            rec[BIN_LAST_SPENT_STATE] = currentState
            return currentState, nil
        else
            -- No state change, don't signal
            return "", nil
        end
    end

    -- Handle conflicting transactions first
    if rec[BIN_CONFLICTING] then
        -- At lanes a transaction that lost a double spend is never pruned.
        if lanesDAH == true then
            if existingDeleteAtHeight then
                assignDeleteAtHeight(rec, nil)
                if rec[BIN_EXTERNAL] then
                    return SIGNAL_DELETE_AT_HEIGHT_UNSET, totalExtraRecs
                end
            end

            return "", nil
        end

        if not existingDeleteAtHeight then
            -- Set the deleteAtHeight for the record
            assignDeleteAtHeight(rec, newDeleteHeight)
            if rec[BIN_EXTERNAL] then
                return SIGNAL_DELETE_AT_HEIGHT_SET, totalExtraRecs, true
            end
        elseif minedFloor and existingDeleteAtHeight < minedFloor then
            -- stamped earlier from a lagging tip, before the record was mined: raise it
            assignDeleteAtHeight(rec, minedFloor)
            if rec[BIN_EXTERNAL] then
                return SIGNAL_DELETE_AT_HEIGHT_SET, totalExtraRecs, true
            end
        end

        return "", nil
    end

    if spentExtraRecs == nil then
        spentExtraRecs = 0
    end

    -- Cache blockIDs size check to avoid recalculation
    local hasBlockIDs = blockIDs and #blockIDs > 0
    local isOnLongestChain = (rec[BIN_UNMINED_SINCE] == nil)
    -- At lanes the mined state is not relied on, so the mined test is left to the pruner's lane rule.
    local mined = lanesDAH == true or (hasBlockIDs and isOnLongestChain)

    -- This is a master record: deleteAtHeight needs every UTXO spent and, except at lanes, a block on the longest chain
    local allSpent = (totalExtraRecs == spentExtraRecs) and (rec[BIN_SPENT_UTXOS] == rec[BIN_RECORD_UTXOS])

    -- Set or update deleteAtHeight if all UTXOs are spent and the record counts as mined (see mined above)
    if allSpent and mined then
        if not existingDeleteAtHeight or existingDeleteAtHeight < newDeleteHeight then
            assignDeleteAtHeight(rec, newDeleteHeight)
            if rec[BIN_EXTERNAL] then
                return SIGNAL_DELETE_AT_HEIGHT_SET, totalExtraRecs
            end
        end
    -- Clear deleteAtHeight if conditions are no longer met
    elseif existingDeleteAtHeight then
        assignDeleteAtHeight(rec, nil)
        if rec[BIN_EXTERNAL] then
            return SIGNAL_DELETE_AT_HEIGHT_UNSET, totalExtraRecs
        end
    end

    return "", nil
end

-- Function to set the 'conflicting' field of a record
-- Parameters:
--   rec: table - The record to update
--   setValue: boolean - The value to set for the 'conflicting' field
--   currentBlockHeight: number - The current block height
--   blockHeightRetention: number - The retention period for the UTXO record
-- Returns:
--   string - A signal indicating the action taken
--          _    ____             __ _ _      _   _
-- ___  ___| |_ / ___|___  _ __  / _| (_) ___| |_(_)_ __   __ _
--/ __|/ _ \ __| |   / _ \| '_ \| |_| | |/ __| __| | '_ \ / _` |
--\__ \  __/  |_ |__| (_) | | | |  _| | | (__| |_| | | | | (_| |
--|___/\___|\__|\____\___/|_| |_|_| |_|_|\___|\__|_|_| |_|\__, |
--                                                        |___/
--
function setConflicting(rec, setValue, currentBlockHeight, blockHeightRetention, lanesDAH)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    rec[BIN_CONFLICTING] = setValue

    local signal, childCount, conflicting = setDeleteAtHeight(rec, currentBlockHeight, blockHeightRetention, lanesDAH)

    aerospike:update(rec)

    response[FIELD_STATUS] = STATUS_OK
    if signal and signal ~= "" then
        response[FIELD_SIGNAL] = signal
        if signal == SIGNAL_DELETE_AT_HEIGHT_SET then
            response[FIELD_DELETE_AT_HEIGHT] = rec[BIN_DELETE_AT_HEIGHT]
        end
        if signal == SIGNAL_DELETE_AT_HEIGHT_SET or signal == SIGNAL_DELETE_AT_HEIGHT_UNSET then
            reportDAHVersion(response, rec)
        end
        if conflicting then
            response[FIELD_CONFLICTING] = true
        end
        if childCount then
            response[FIELD_CHILD_COUNT] = childCount
        end
    end

    reportPageState(response, rec)

    return response
end

-- Function to preserve a transaction until a specific block height
-- This removes any existing deleteAtHeight and sets preserveUntil
-- Parameters:
--   rec: table - The record to update
--   blockHeight: number - The block height to preserve until
-- Returns:
--   string - A signal indicating the action taken
--                                          _   _       _   _ _
--  _ __  _ __ ___  ___  ___ _ ____   _____| | | |_ __ | |_(_) |
-- | '_ \| '__/ _ \/ __|/ _ \ '__\ \ / / _ \ | | | '_ \| __| | |
-- | |_) | | |  __/\__ \  __/ |   \ V /  __/ |_| | | | | |_| | |
-- | .__/|_|  \___||___/\___|_|    \_/ \___|\___/|_| |_|\__|_|_|
-- |_|

function preserveUntil(rec, blockHeight)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    -- Remove deleteAtHeight if it exists
    assignDeleteAtHeight(rec, nil)

    -- Set preserveUntil
    rec[BIN_PRESERVE_UNTIL] = blockHeight

    -- Update the record
    aerospike:update(rec)

    response[FIELD_STATUS] = STATUS_OK
    reportDAHVersion(response, rec)

    -- Check if we need to signal external file handling
    if rec[BIN_EXTERNAL] then
        response[FIELD_SIGNAL] = SIGNAL_PRESERVE
    end

    return response
end

--            _     _ ____       _      _           _  ____ _     _ _     _
--   __ _  __| | __| |  _ \  ___| | ___| |_ ___  __| |/ ___| |__ (_) | __| |_ __ ___ _ __
--  / _` |/ _` |/ _` | | | |/ _ \ |/ _ \ __/ _ \/ _` | |   | '_ \| | |/ _` | '__/ _ \ '_ \
-- | (_| | (_| | (_| | |_| |  __/ |  __/ ||  __/ (_| | |___| | | | | | (_| | | |  __/ | | |
--  \__,_|\__,_|\__,_|____/ \___|_|\___|\__\___|\__,_|\____|_| |_|_|_|\__,_|_|  \___|_| |_|
--

-- Adds child transaction hashes to the deletedChildren map on a parent record.
-- If the record does not exist, returns TX_NOT_FOUND (no error raised).
-- Parameters:
--   rec: record - The parent transaction record
--   childHashes: list - List of child transaction hash strings to mark as deleted
function addDeletedChildren(rec, childHashes)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    local deletedChildren = rec[BIN_DELETED_CHILDREN]
    if deletedChildren == nil then
        deletedChildren = map()
    end

    for childHash in list.iterator(childHashes) do
        deletedChildren[childHash] = true
    end

    rec[BIN_DELETED_CHILDREN] = deletedChildren
    aerospike:update(rec)

    response[FIELD_STATUS] = STATUS_OK

    return response
end

-- Function to set the 'conflicting' field of a record
-- Parameters:
--   rec: table - The record to update
--   setValue: boolean - The value to set for the 'conflicting' field
-- Returns:
--   string - A signal indicating the action taken
--           _   _               _            _
--  ___  ___| |_| |    ___   ___| | _____  __| |
-- / __|/ _ \ __| |   / _ \ / __| |/ / _ \/ _` |
-- \__ \  __/ |_| |__| (_) | (__|   <  __/ (_| |
-- |___/\___|\__|_____\___/ \___|_|\_\___|\__,_|
--
function setLocked(rec, setValue, keepDAH)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    local totalExtraRecs = rec[BIN_TOTAL_EXTRA_RECS] or 0

    rec[BIN_LOCKED] = setValue

    -- Remove any existing deleteAtHeight when locking, except for the running cap's lock at lanes
    -- (keepDAH): there no mined write stamps the record again after its unlock, and the pruner's
    -- lane rule keeps an unmined record whatever its stamp
    if setValue and not keepDAH and rec[BIN_DELETE_AT_HEIGHT] then
        assignDeleteAtHeight(rec, nil)
    end

    aerospike:update(rec)

    response[FIELD_STATUS] = STATUS_OK
    response[FIELD_CHILD_COUNT] = totalExtraRecs

    -- the caller clears the pages of a locked master with this version, from the master's response
    if rec[BIN_TOTAL_EXTRA_RECS] ~= nil then
        reportDAHVersion(response, rec)
    end

    return response
end


-- Increment the number of records and set deleteAtHeight if necessary
--  _                                          _   ____                   _   _____      _             ____
-- (_)_ __   ___ _ __ ___ _ __ ___   ___ _ __ | |_/ ___| _ __   ___ _ __ | |_| ____|_  _| |_ _ __ __ _|  _ \ ___  ___ ___
-- | | '_ \ / __| '__/ _ \ '_ ` _ \ / _ \ '_ \| __\___ \| '_ \ / _ \ '_ \| __|  _| \ \/ / __| '__/ _` | |_) / _ \/ __/ __|
-- | | | | | (__| | |  __/ | | | | |  __/ | | | |_ ___) | |_) |  __/ | | | |_| |___ >  <| |_| | | (_| |  _ <  __/ (__\__ \
-- |_|_| |_|\___|_|  \___|_| |_| |_|\___|_| |_|\__|____/| .__/ \___|_| |_|\__|_____/_/\_\\__|_|  \__,_|_| \_\___|\___|___/
--                                                     |_|
function incrementSpentExtraRecs(rec, inc, currentBlockHeight, blockHeightRetention, lanesDAH)
    local response = map()

    if not aerospike:exists(rec) then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_TX_NOT_FOUND
        response[FIELD_MESSAGE] = ERR_TX_NOT_FOUND

        return response
    end

    local totalExtraRecs = rec[BIN_TOTAL_EXTRA_RECS]
    if totalExtraRecs == nil then
        response[FIELD_STATUS] = STATUS_ERROR
        response[FIELD_ERROR_CODE] = ERROR_CODE_INVALID_PARAMETER
        response[FIELD_MESSAGE] = ERR_TOTAL_EXTRA_RECS

        return response
    end

    local spentExtraRecs = rec[BIN_SPENT_EXTRA_RECS]
    if spentExtraRecs == nil then
        spentExtraRecs = 0
    end

    spentExtraRecs = spentExtraRecs + inc

    -- Clamp to valid range instead of erroring. The counter can drift out of
    -- sync when spend/unspend rollbacks are interrupted (e.g. context cancellation
    -- during DEVICE_OVERLOAD). Clamping keeps the node alive — Go verifies
    -- children before acting on DAH signals, so a drifted counter is harmless.
    if spentExtraRecs < 0 then
        spentExtraRecs = 0
    end

    if spentExtraRecs > totalExtraRecs then
        spentExtraRecs = totalExtraRecs
    end

    rec[BIN_SPENT_EXTRA_RECS] = spentExtraRecs

    local signal, childCount, conflicting = setDeleteAtHeight(rec, currentBlockHeight, blockHeightRetention, lanesDAH)

    aerospike:update(rec)

    response[FIELD_STATUS] = STATUS_OK
    if signal and signal ~= "" then
        response[FIELD_SIGNAL] = signal
        if signal == SIGNAL_DELETE_AT_HEIGHT_SET then
            response[FIELD_DELETE_AT_HEIGHT] = rec[BIN_DELETE_AT_HEIGHT]
        end
        if signal == SIGNAL_DELETE_AT_HEIGHT_SET or signal == SIGNAL_DELETE_AT_HEIGHT_UNSET then
            reportDAHVersion(response, rec)
        end
        if conflicting then
            response[FIELD_CONFLICTING] = true
        end
        if childCount then
            response[FIELD_CHILD_COUNT] = childCount
        end
    end

    return response
end

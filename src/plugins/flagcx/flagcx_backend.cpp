/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 BAAI. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include "flagcx_backend.h"
#include "serdes/serdes.h"
#include <cstdlib>
#include <cstring>
#include <set>

static int
getNixlParam(const nixl_b_params_t *custom_params, const std::string &key, int default_value) {
    if (!custom_params) return default_value;
    auto it = custom_params->find(key);
    if (it == custom_params->end()) return default_value;
    try {
        return std::stoi(it->second);
    } catch (const std::exception &) {
        return default_value;
    }
}

// ---------------------------------------------------------------------------
// Constructor
// ---------------------------------------------------------------------------
// 1. Call flagcxP2pInit() to initialize the P2P subsystem (loads net adaptor).
// 2. Call flagcxP2pEngineCreate(&engine_, gpu_dev, &connInfo_) with gpu_dev
//    defaulting to -1 (deferred init). The engine must bind the OOB listening
//    socket immediately so that connInfo_ contains a valid IP:port for
//    getConnInfo() — NIXL calls getConnInfo() during createBackend(), before
//    any registerMem(). RDMA/GPU data-plane initialization is deferred until
//    the first flagcxP2pRegMr() call, where the actual GPU device is
//    determined from the devId parameter (originating from nixlBlobDesc.devId,
//    which vLLM populates via cache.get_device()).
//    Reference: UCCL follows the same pattern — NICEndpoint binds the OOB
//    port in its constructor, but initialize_engine() runs on first reg().
// 3. Start the background listener thread that accepts incoming connections.
// ---------------------------------------------------------------------------
nixlFlagcxEngine::nixlFlagcxEngine(const nixlBackendInitParams *init_params)
    : nixlBackendEngine(init_params),
      engine_(nullptr),
      stop_listener_(false) {

    local_agent_name_ = init_params->localAgent;
    nixl_b_params_t *custom_params = init_params->customParams;
    int gpu_dev = getNixlParam(custom_params, "gpu_dev", -1);

    // TODO: flagcxP2pInit();
    // TODO: flagcxP2pEngineCreate(&engine_, gpu_dev, &connInfo_);

    listener_thread_ = std::thread(&nixlFlagcxEngine::startListener, this);
}

// ---------------------------------------------------------------------------
// Destructor
// ---------------------------------------------------------------------------
// 1. Set stop_listener_ = true, call flagcxP2pStopAccept(engine_) to unblock
//    the accept loop, then join the listener thread.
// 2. Iterate mem_reg_info_ and call flagcxP2pDeregMr(engine_, mr) for each.
// 3. Iterate connected_agents_ and call flagcxP2pCloseConn(conn) for each.
// 4. Call flagcxP2pEngineDestroy(engine_) to tear down the engine.
// ---------------------------------------------------------------------------
nixlFlagcxEngine::~nixlFlagcxEngine() {
    stop_listener_ = true;

    // TODO: flagcxP2pStopAccept(engine_);

    if (listener_thread_.joinable()) {
        listener_thread_.join();
    }

    {
        std::lock_guard<std::mutex> lock(mem_mutex_);
        for (auto &[addr, priv] : mem_reg_info_) {
            // TODO: flagcxP2pDeregMr(engine_, priv->mr);
            delete priv;
        }
        mem_reg_info_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        for (auto &[agent_name, conn] : connected_agents_) {
            // TODO: flagcxP2pCloseConn(conn);
        }
        connected_agents_.clear();
    }

    // TODO: flagcxP2pEngineDestroy(engine_);
}

// ---------------------------------------------------------------------------
// startListener (background thread)
// ---------------------------------------------------------------------------
// Loop calling flagcxP2pAccept(engine_, &conn, &remoteInfo) to accept
// incoming connections from remote agents. Store each accepted connection in
// connected_agents_ keyed by a string identifier extracted from remoteInfo.
// After each accept, if the P2P engine requires a per-connection notification
// listener (like UCCL's uccl_engine_start_listener), start it here so that
// the accepted side can also receive notifications.
// The loop exits when stop_listener_ is set and flagcxP2pStopAccept()
// unblocks the accept call.
// ---------------------------------------------------------------------------
void
nixlFlagcxEngine::startListener() {
    while (!stop_listener_) {
        // TODO: flagcxP2pConn_t conn;
        // TODO: flagcxP2pConnInfo_t remoteInfo;
        // TODO: int ret = flagcxP2pAccept(engine_, &conn, &remoteInfo);
        // TODO: if (ret != 0) {
        // TODO:     if (stop_listener_) break;
        // TODO:     continue;
        // TODO: }
        // TODO: If needed: flagcxP2pStartConnListener(conn);
        // TODO: Extract remote agent identifier from remoteInfo
        // TODO: {
        // TODO:     std::lock_guard<std::mutex> lock(conn_mutex_);
        // TODO:     connected_agents_[remote_id] = conn;
        // TODO: }
        break; // stub: exit immediately until implemented
    }
}

nixl_mem_list_t
nixlFlagcxEngine::getSupportedMems() const {
    nixl_mem_list_t mems;
    mems.push_back(DRAM_SEG);
    mems.push_back(VRAM_SEG);
    return mems;
}

// ---------------------------------------------------------------------------
// getConnInfo
// ---------------------------------------------------------------------------
// Serialize the local flagcxP2pConnInfo_t to a string using
// flagcxP2pSerializeConnInfo(&connInfo_, buf, sizeof(buf)).
// connInfo_ contains a valid OOB IP:port immediately after EngineCreate —
// the engine binds the listening socket at construction time. The GPU index
// portion may be a placeholder (-1 or 0) until the first flagcxP2pRegMr()
// triggers full initialization, but that's fine: the connection info is used
// for TCP OOB setup, not RDMA data-plane addressing.
// NIXL calls getConnInfo() during createBackend(), before registerMem().
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::getConnInfo(std::string &str) const {
    // TODO: char buf[1024];
    // TODO: flagcxP2pSerializeConnInfo(&connInfo_, buf, sizeof(buf));
    // TODO: str = std::string(buf);
    // TODO: return NIXL_SUCCESS;
    return NIXL_ERR_NOT_SUPPORTED;
}

// ---------------------------------------------------------------------------
// loadRemoteConnInfo
// ---------------------------------------------------------------------------
// 1. Deserialize the remote connection info string back to a
//    flagcxP2pConnInfo_t using flagcxP2pDeserializeConnInfo().
// 2. Call flagcxP2pConnect(engine_, &remoteInfo, &conn) to establish
//    a connection to the remote agent.
// 3. If the P2P engine requires a per-connection notification listener
//    (like UCCL's uccl_engine_start_listener), start it here so that
//    incoming notifications on this connection are received.
// 4. Store the connection handle in connected_agents_[remote_agent].
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::loadRemoteConnInfo(const std::string &remote_agent,
                                     const std::string &remote_conn_info) {
    // TODO: flagcxP2pConnInfo_t remoteInfo;
    // TODO: flagcxP2pDeserializeConnInfo(remote_conn_info.c_str(),
    // TODO:                              remote_conn_info.size(), &remoteInfo);
    // TODO: flagcxP2pConn_t conn;
    // TODO: flagcxP2pConnect(engine_, &remoteInfo, &conn);
    // TODO: If needed: flagcxP2pStartConnListener(conn);
    // TODO: std::lock_guard<std::mutex> lock(conn_mutex_);
    // TODO: connected_agents_[remote_agent] = conn;
    // TODO: return NIXL_SUCCESS;
    return NIXL_ERR_NOT_SUPPORTED;
}

// Connection already established in loadRemoteConnInfo; this is a no-op.
nixl_status_t
nixlFlagcxEngine::connect(const std::string &remote_agent) {
    return NIXL_SUCCESS;
}

// ---------------------------------------------------------------------------
// disconnect
// ---------------------------------------------------------------------------
// Look up the connection handle in connected_agents_ for remote_agent,
// call flagcxP2pCloseConn(conn), then erase the entry.
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::disconnect(const std::string &remote_agent) {
    std::lock_guard<std::mutex> lock(conn_mutex_);
    auto conn_iter = connected_agents_.find(remote_agent);
    if (conn_iter == connected_agents_.end()) {
        NIXL_ERROR << "No connection found for remote agent: " << remote_agent;
        return NIXL_ERR_BACKEND;
    }

    // TODO: flagcxP2pCloseConn(conn_iter->second);
    connected_agents_.erase(remote_agent);
    return NIXL_SUCCESS;
}

// ---------------------------------------------------------------------------
// registerMem
// ---------------------------------------------------------------------------
// 1. Lock mem_mutex_, check mem_reg_info_ for existing registration at
//    mem.addr. If found, increment ref_cnt and return.
// 2. Otherwise call flagcxP2pRegMr(engine_, addr, size, type, devId, &mr, &desc)
//    where type is 1 for VRAM_SEG, 0 for DRAM_SEG, and devId is from
//    nixlBlobDesc.devId (populated by vLLM via cache.get_device()).
//    If the engine was created with gpu_dev=-1 (deferred init), the P2P engine
//    uses this devId on the first RegMr call to complete initialization
//    (bind to GPU, set up RDMA resources, populate connInfo_).
//    Returns both a local MR handle and a remote descriptor that peers
//    need for one-sided RDMA operations.
// 3. Create nixlFlagcxBackendMD, populate fields, store in mem_reg_info_.
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::registerMem(const nixlBlobDesc &mem,
                              const nixl_mem_t &nixl_mem,
                              nixlBackendMD *&out) {
    std::lock_guard<std::mutex> lock(mem_mutex_);

    if (mem_reg_info_.count(mem.addr)) {
        auto priv = mem_reg_info_[mem.addr];
        priv->ref_cnt++;
        out = priv;
        return NIXL_SUCCESS;
    }

    // TODO: flagcxP2pMr_t mr;
    // TODO: flagcxP2pRemoteDesc_t desc;
    // TODO: int type = (nixl_mem == VRAM_SEG) ? 1 : 0;
    // TODO: flagcxP2pRegMr(engine_, (void *)mem.addr, mem.len, type, mem.devId, &mr, &desc);

    auto priv = new nixlFlagcxBackendMD(true);
    priv->addr = (void *)mem.addr;
    priv->length = mem.len;
    priv->ref_cnt = 1;
    // TODO: priv->mr = mr;
    // TODO: priv->remoteDesc = desc;

    out = priv;
    mem_reg_info_[mem.addr] = priv;
    return NIXL_SUCCESS;
}

// ---------------------------------------------------------------------------
// deregisterMem
// ---------------------------------------------------------------------------
// Decrement ref_cnt. If it reaches 0, call flagcxP2pDeregMr(engine_, mr)
// and remove the entry from mem_reg_info_.
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::deregisterMem(nixlBackendMD *meta) {
    std::lock_guard<std::mutex> lock(mem_mutex_);
    auto priv = static_cast<nixlFlagcxBackendMD *>(meta);
    priv->ref_cnt--;
    if (priv->ref_cnt > 0) return NIXL_SUCCESS;

    // TODO: flagcxP2pDeregMr(engine_, priv->mr);

    mem_reg_info_.erase((uint64_t)priv->addr);
    delete priv;
    return NIXL_SUCCESS;
}

// ---------------------------------------------------------------------------
// getPublicData
// ---------------------------------------------------------------------------
// Hex-encode the flagcxP2pRemoteDesc_t (64 bytes -> 128 hex chars).
// This is the equivalent of UCCL's fifo_item serialization. The remote
// descriptor contains (base VA, rkey, size) needed for one-sided RDMA ops.
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::getPublicData(const nixlBackendMD *meta, std::string &str) const {
    auto *priv = (nixlFlagcxBackendMD *)meta;

    const char *raw = reinterpret_cast<const char *>(&priv->remoteDesc);
    str.clear();
    str.reserve(sizeof(flagcxP2pRemoteDesc_t) * 2);
    for (size_t i = 0; i < sizeof(flagcxP2pRemoteDesc_t); i++) {
        char hex[3];
        snprintf(hex, sizeof(hex), "%02x", static_cast<unsigned char>(raw[i]));
        str += hex;
    }

    return NIXL_SUCCESS;
}

// ---------------------------------------------------------------------------
// loadRemoteMD
// ---------------------------------------------------------------------------
// Decode the hex string from input.metaInfo back into a flagcxP2pRemoteDesc_t.
// This is the inverse of getPublicData — the remote descriptor is used by
// prepXfer/postXfer to address remote memory for one-sided RDMA operations.
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::loadRemoteMD(const nixlBlobDesc &input,
                               const nixl_mem_t &nixl_mem,
                               const std::string &remote_agent,
                               nixlBackendMD *&output) {
    auto *rmd = new nixlFlagcxBackendMD(false);
    rmd->addr = (void *)input.addr;
    rmd->length = input.len;
    rmd->ref_cnt = 1;

    const std::string &hex_str = input.metaInfo;
    if (hex_str.length() != sizeof(flagcxP2pRemoteDesc_t) * 2) {
        NIXL_ERROR << "Invalid remote descriptor hex string length: " << hex_str.length()
                   << " (expected " << sizeof(flagcxP2pRemoteDesc_t) * 2 << ")";
        delete rmd;
        return NIXL_ERR_INVALID_PARAM;
    }

    char *raw = reinterpret_cast<char *>(&rmd->remoteDesc);
    for (size_t i = 0; i < sizeof(flagcxP2pRemoteDesc_t); i++) {
        unsigned int byte;
        sscanf(hex_str.c_str() + i * 2, "%02x", &byte);
        raw[i] = static_cast<char>(byte);
    }

    output = rmd;
    return NIXL_SUCCESS;
}

// Copy fields from private (registered) MD to a non-private MD for local
// descriptor lists. Mirrors UCCL's loadLocalMD pattern.
nixl_status_t
nixlFlagcxEngine::loadLocalMD(nixlBackendMD *input, nixlBackendMD *&output) {
    auto *input_md = static_cast<nixlFlagcxBackendMD *>(input);
    auto *output_md = static_cast<nixlFlagcxBackendMD *>(output);

    output_md->addr = input_md->addr;
    output_md->length = input_md->length;
    output_md->ref_cnt = 1;
    output_md->mr = input_md->mr;
    output_md->remoteDesc = input_md->remoteDesc;

    return NIXL_SUCCESS;
}

nixl_status_t
nixlFlagcxEngine::unloadMD(nixlBackendMD *input) {
    delete static_cast<nixlFlagcxBackendMD *>(input);
    return NIXL_SUCCESS;
}

// ---------------------------------------------------------------------------
// prepXfer
// ---------------------------------------------------------------------------
// 1. Look up the connection for remote_agent in connected_agents_.
// 2. Create a nixlFlagcxReqH with the connection handle.
// 3. For each descriptor pair, copy the remote descriptor from the remote
//    MD into req->remoteDescs[i]. Adjust the offset within the remote
//    descriptor based on (remote[i].addr - rmd->addr).
// 4. If opt_args has a notification message, store it in req->notif_msg.
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::prepXfer(const nixl_xfer_op_t &operation,
                           const nixl_meta_dlist_t &local,
                           const nixl_meta_dlist_t &remote,
                           const std::string &remote_agent,
                           nixlBackendReqH *&handle,
                           const nixl_opt_b_args_t *opt_args) const {
    handle = nullptr;

    flagcxP2pConn_t conn;
    {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        auto conn_iter = connected_agents_.find(remote_agent);
        if (conn_iter == connected_agents_.end()) {
            NIXL_ERROR << "No connection found for remote agent: " << remote_agent;
            return NIXL_ERR_BACKEND;
        }
        conn = conn_iter->second;
    }

    size_t lcnt = local.descCount();
    size_t rcnt = remote.descCount();
    if (lcnt != rcnt) {
        NIXL_ERROR << "Local and remote descriptor counts don't match: " << lcnt << " != " << rcnt;
        return NIXL_ERR_INVALID_PARAM;
    }

    auto *req = new nixlFlagcxReqH(conn);
    req->reqs.resize(lcnt);
    req->remoteDescs.resize(lcnt);

    std::lock_guard<std::mutex> lock(mem_mutex_);
    for (size_t i = 0; i < lcnt; i++) {
        auto *lmd = static_cast<nixlFlagcxBackendMD *>(local[i].metadataP);
        auto *rmd = static_cast<nixlFlagcxBackendMD *>(remote[i].metadataP);

        // Validate the local address is registered
        auto local_mem_iter = mem_reg_info_.find((uint64_t)lmd->addr);
        if (local_mem_iter == mem_reg_info_.end()) {
            NIXL_ERROR << "Local memory not registered for address: " << std::hex << lmd->addr;
            delete req;
            return NIXL_ERR_BACKEND;
        }

        req->remoteDescs[i] = rmd->remoteDesc;
        // TODO: Update remote desc offset: remote[i].addr - (uintptr_t)rmd->addr
    }

    if (opt_args && opt_args->hasNotif) {
        req->notif_msg = opt_args->notifMsg;
    }

    handle = req;
    return NIXL_SUCCESS;
}

// ---------------------------------------------------------------------------
// postXfer
// ---------------------------------------------------------------------------
// For each descriptor pair:
// 1. Compute local offset: local[i].addr - (uintptr_t)lmd->addr
// 2. Compute remote offset: remote[i].addr - (uintptr_t)rmd->addr
// 3. For NIXL_WRITE: call flagcxP2pPut(conn, localOff, remoteOff, size,
//    lmd->mr, &req->remoteDescs[i], &req->reqs[i])
// 4. For NIXL_READ: call flagcxP2pGet(conn, localOff, remoteOff, size,
//    &req->remoteDescs[i], lmd->mr, &req->reqs[i])
// Return NIXL_IN_PROG to indicate the transfer is in progress.
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::postXfer(const nixl_xfer_op_t &operation,
                           const nixl_meta_dlist_t &local,
                           const nixl_meta_dlist_t &remote,
                           const std::string &remote_agent,
                           nixlBackendReqH *&handle,
                           const nixl_opt_b_args_t *opt_args) const {
    auto *req = static_cast<nixlFlagcxReqH *>(handle);

    size_t lcnt = local.descCount();

    for (size_t i = 0; i < lcnt; i++) {
        auto *lmd = static_cast<nixlFlagcxBackendMD *>(local[i].metadataP);
        auto *rmd = static_cast<nixlFlagcxBackendMD *>(remote[i].metadataP);

        size_t localOff = local[i].addr - (uintptr_t)lmd->addr;
        size_t remoteOff = remote[i].addr - (uintptr_t)rmd->addr;
        size_t size = local[i].len;

        // TODO: flagcxP2pReq_t p2pReq;
        // TODO: if (operation == NIXL_WRITE) {
        // TODO:     flagcxP2pPut(req->conn, localOff, remoteOff, size,
        // TODO:                  lmd->mr, &req->remoteDescs[i], &p2pReq);
        // TODO: } else {
        // TODO:     flagcxP2pGet(req->conn, localOff, remoteOff, size,
        // TODO:                  &req->remoteDescs[i], lmd->mr, &p2pReq);
        // TODO: }
        // TODO: req->reqs[i] = p2pReq;
    }

    if (opt_args && opt_args->hasNotif) {
        req->notif_msg = opt_args->notifMsg;
    }

    return NIXL_IN_PROG;
}

// ---------------------------------------------------------------------------
// checkXfer
// ---------------------------------------------------------------------------
// Loop over all req->reqs and call flagcxP2pTest(&req->reqs[i]) for each.
// If any request is not complete, return NIXL_IN_PROG.
// When all requests are done:
// 1. If notif_msg is non-empty, serialize using nixlSerDes and send via
//    flagcxP2pSendNotif(conn, &notify_msg). The notification message format
//    uses flagcxP2pNotifyMsg_t with fields {name, msg} matching UCCL's
//    notify_msg_t.
// 2. Return NIXL_SUCCESS.
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::checkXfer(nixlBackendReqH *handle) const {
    if (!handle) return NIXL_ERR_INVALID_PARAM;

    auto *req = dynamic_cast<nixlFlagcxReqH *>(handle);
    if (!req) return NIXL_ERR_INVALID_PARAM;

    // TODO: for (size_t i = 0; i < req->reqs.size(); i++) {
    // TODO:     int done = 0;
    // TODO:     flagcxP2pTest(&req->reqs[i], &done);
    // TODO:     if (!done) return NIXL_IN_PROG;
    // TODO: }

    // All transfers complete — send notification if present
    // TODO: if (!req->notif_msg.empty()) {
    // TODO:     nixlSerDes ser_des;
    // TODO:     ser_des.addStr("msg", req->notif_msg);
    // TODO:     std::string serialized = ser_des.exportStr();
    // TODO:
    // TODO:     flagcxP2pNotifyMsg_t notify_msg = {};
    // TODO:     strncpy(notify_msg.name, local_agent_name_.c_str(),
    // TODO:             sizeof(notify_msg.name) - 1);
    // TODO:     memcpy(notify_msg.msg, serialized.c_str(), serialized.size());
    // TODO:     flagcxP2pSendNotif(req->conn, &notify_msg);
    // TODO: }

    return NIXL_SUCCESS;
}

nixl_status_t
nixlFlagcxEngine::releaseReqH(nixlBackendReqH *handle) const {
    if (!handle) return NIXL_SUCCESS;
    auto *req = dynamic_cast<nixlFlagcxReqH *>(handle);
    delete req;
    return NIXL_SUCCESS;
}

// ---------------------------------------------------------------------------
// genNotif
// ---------------------------------------------------------------------------
// Send a standalone notification to a remote agent (not tied to a transfer).
// 1. Look up connection in connected_agents_.
// 2. Serialize msg using nixlSerDes (addStr("msg", msg), exportStr()).
// 3. Populate flagcxP2pNotifyMsg_t with local_agent_name_ and serialized msg.
// 4. Call flagcxP2pSendNotif(conn, &notify_msg).
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::genNotif(const std::string &remote_agent, const std::string &msg) const {
    std::lock_guard<std::mutex> lock(conn_mutex_);
    auto conn_iter = connected_agents_.find(remote_agent);
    if (conn_iter == connected_agents_.end()) {
        NIXL_ERROR << "No connection found for remote agent: " << remote_agent;
        return NIXL_ERR_BACKEND;
    }

    // TODO: nixlSerDes ser_des;
    // TODO: ser_des.addStr("msg", msg);
    // TODO: std::string serialized = ser_des.exportStr();
    // TODO:
    // TODO: flagcxP2pNotifyMsg_t notify_msg = {};
    // TODO: strncpy(notify_msg.name, local_agent_name_.c_str(),
    // TODO:         sizeof(notify_msg.name) - 1);
    // TODO: memcpy(notify_msg.msg, serialized.c_str(), serialized.size());
    // TODO: flagcxP2pSendNotif(conn_iter->second, &notify_msg);

    return NIXL_ERR_NOT_SUPPORTED;
}

// ---------------------------------------------------------------------------
// getNotifs
// ---------------------------------------------------------------------------
// 1. Call flagcxP2pGetNotifs(&msgs, &count) to retrieve pending notifications.
// 2. For each message, deserialize using nixlSerDes (importStr, getStr("msg")).
// 3. Push (remote_name, msg) pairs into notif_list.
// The notification message format matches UCCL's notify_msg_t: a fixed-size
// struct with {name[128], msg[1024]} fields.
// ---------------------------------------------------------------------------
nixl_status_t
nixlFlagcxEngine::getNotifs(notif_list_t &notif_list) {
    if (notif_list.size() != 0) return NIXL_ERR_INVALID_PARAM;

    // TODO: std::vector<flagcxP2pNotifyMsg_t> notify_msgs;
    // TODO: int count = 0;
    // TODO: flagcxP2pGetNotifs(&notify_msgs, &count);
    // TODO: for (int i = 0; i < count; i++) {
    // TODO:     std::string serialized_str(notify_msgs[i].msg,
    // TODO:                                sizeof(notify_msgs[i].msg));
    // TODO:     nixlSerDes ser_des;
    // TODO:     nixl_status_t ret = ser_des.importStr(serialized_str);
    // TODO:     if (ret != NIXL_SUCCESS) continue;
    // TODO:     std::string remote_name(notify_msgs[i].name);
    // TODO:     std::string msg = ser_des.getStr("msg");
    // TODO:     notif_list.push_back(std::make_pair(remote_name, msg));
    // TODO: }

    return NIXL_SUCCESS;
}

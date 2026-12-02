// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "recycler/recycler_schedule.h"

#include <chrono>
#include <memory>
#include <string_view>
#include <utility>

#include "common/config.h"
#include "cpp/sync_point.h"
#include "meta-store/keys.h"
#include "meta-store/txn_kv.h"
#include "meta-store/txn_kv_error.h"
#include "recycler/util.h"

namespace doris::cloud {
namespace {

bool load_packed_lease(Transaction& txn, std::string_view key, JobRecyclePB* job) {
    std::string value;
    const auto err = txn.get(key, &value);
    return err == TxnErrorCode::TXN_KEY_NOT_FOUND ||
           (err == TxnErrorCode::TXN_OK && job->ParseFromString(value));
}

bool owns_packed_lease(const RecyclerLease& lease, const JobRecyclePB& current) {
    return current.status() == JobRecyclePB::BUSY &&
           current.ip_port() == lease.packed_record.ip_port();
}

} // namespace

int64_t recycler_wall_time_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

std::string recycler_lease_key(const std::string& instance_id, RecycleWork work) {
    return work == RecycleWork::PACKED_FILE ? job_recycle_task_key(instance_id, "packed_file")
                                            : job_recycle_key({instance_id});
}

RecycleClaim acquire_recycler_lease(TxnKv* kv, const std::string& instance_id, RecycleWork work,
                                    const std::string& owner, int64_t interval_ms,
                                    RecyclerLease* lease) {
    std::unique_ptr<Transaction> txn;
    if (kv->create_txn(&txn) != TxnErrorCode::TXN_OK) {
        return RecycleClaim::RETRY;
    }
    InstanceInfoPB instance;
    std::string value;
    auto err = txn->get(instance_key({instance_id}), &value);
    if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) {
        return RecycleClaim::SKIP;
    }
    if (err != TxnErrorCode::TXN_OK || !instance.ParseFromString(value)) {
        return RecycleClaim::RETRY;
    }
    const bool deleted = instance.status() == InstanceInfoPB::DELETED;
    if (instance.status() != InstanceInfoPB::NORMAL && (!deleted || work != RecycleWork::REGULAR)) {
        return RecycleClaim::SKIP;
    }

    auto key = recycler_lease_key(instance_id, work);
    const auto now = recycler_wall_time_ms();
    if (work != RecycleWork::PACKED_FILE) {
        if (deleted) {
            // A packed claim reads NORMAL in its own claim transaction. After DROP commits,
            // this read sees any earlier packed claim and no new packed claim can commit.
            JobRecyclePB packed;
            if (!load_packed_lease(*txn, recycler_lease_key(instance_id, RecycleWork::PACKED_FILE),
                                   &packed) ||
                is_recycle_job_active(packed, now)) {
                return RecycleClaim::RETRY;
            }
        }
        if (prepare_instance_recycle_job(txn.get(), key, instance_id, owner, interval_ms) != 0) {
            return RecycleClaim::RETRY;
        }
        *lease = {std::move(key), std::move(instance), {}, work, now};
        return RecycleClaim::ACQUIRED;
    }

    JobRecyclePB job;
    if (!load_packed_lease(*txn, key, &job) || is_recycle_job_active(job, now) ||
        (interval_ms > 0 && now - job.last_finish_time_ms() < interval_ms)) {
        return RecycleClaim::RETRY;
    }
    job.set_instance_id(instance_id);
    job.set_ip_port(owner);
    job.set_status(JobRecyclePB::BUSY);
    job.set_expiration_time_ms(now + config::recycle_job_lease_expired_ms);
    txn->put(key, job.SerializeAsString());
    TEST_SYNC_POINT("acquire_recycler_lease.before_commit");
    err = txn->commit();
    RecyclerLease acquired {std::move(key), std::move(instance), std::move(job), work, now};
    if (err == TxnErrorCode::TXN_MAYBE_COMMITTED) {
        JobRecyclePB confirmed;
        if (kv->create_txn(&txn) != TxnErrorCode::TXN_OK ||
            !load_packed_lease(*txn, acquired.key, &confirmed) ||
            !owns_packed_lease(acquired, confirmed) ||
            confirmed.expiration_time_ms() != acquired.packed_record.expiration_time_ms()) {
            return RecycleClaim::RETRY;
        }
    } else if (err != TxnErrorCode::TXN_OK) {
        return RecycleClaim::RETRY;
    }
    *lease = std::move(acquired);
    return RecycleClaim::ACQUIRED;
}

RecycleRenewal renew_packed_recycle_lease(TxnKv* kv, RecyclerLease* lease) {
    std::unique_ptr<Transaction> txn;
    if (kv->create_txn(&txn) != TxnErrorCode::TXN_OK) {
        return RecycleRenewal::RETRY;
    }
    JobRecyclePB current;
    if (!load_packed_lease(*txn, lease->key, &current)) {
        return RecycleRenewal::RETRY;
    }
    const auto now = recycler_wall_time_ms();
    if (!owns_packed_lease(*lease, current) || current.expiration_time_ms() <= now) {
        return RecycleRenewal::STOP;
    }
    std::string value;
    const auto err = txn->get(instance_key({lease->instance.instance_id()}), &value);
    if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) {
        return RecycleRenewal::STOP;
    }
    InstanceInfoPB latest;
    if (err != TxnErrorCode::TXN_OK || !latest.ParseFromString(value)) {
        return RecycleRenewal::RETRY;
    }
    if (latest.status() != InstanceInfoPB::NORMAL) {
        return RecycleRenewal::STOP;
    }
    const auto deadline = now + config::recycle_job_lease_expired_ms;
    current.set_expiration_time_ms(deadline);
    txn->put(lease->key, current.SerializeAsString());
    const auto committed = txn->commit();
    if (committed == TxnErrorCode::TXN_MAYBE_COMMITTED) {
        JobRecyclePB confirmed;
        if (kv->create_txn(&txn) != TxnErrorCode::TXN_OK ||
            !load_packed_lease(*txn, lease->key, &confirmed) ||
            !owns_packed_lease(*lease, confirmed) || confirmed.expiration_time_ms() != deadline) {
            return RecycleRenewal::RETRY;
        }
    } else if (committed != TxnErrorCode::TXN_OK) {
        return RecycleRenewal::RETRY;
    }
    lease->packed_record.set_expiration_time_ms(deadline);
    return RecycleRenewal::CONTINUE;
}

} // namespace doris::cloud

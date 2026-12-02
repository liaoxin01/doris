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

#pragma once

#include <gen_cpp/cloud.pb.h>

#include <cstdint>
#include <string>

namespace doris::cloud {

class TxnKv;

enum class RecycleWork { REGULAR, PACKED_FILE };

struct RecyclerLease {
    std::string key;
    InstanceInfoPB instance;
    JobRecyclePB packed_record;
    RecycleWork work;
    int64_t start_time_ms;
};

enum class RecycleClaim { ACQUIRED, RETRY, SKIP };
enum class RecycleRenewal { CONTINUE, STOP, RETRY };

std::string recycler_lease_key(const std::string& instance_id, RecycleWork work);
int64_t recycler_wall_time_ms();

RecycleClaim acquire_recycler_lease(TxnKv* kv, const std::string& instance_id, RecycleWork work,
                                    const std::string& owner, int64_t interval_ms,
                                    RecyclerLease* lease);
RecycleRenewal renew_packed_recycle_lease(TxnKv* kv, RecyclerLease* lease);

} // namespace doris::cloud

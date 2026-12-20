//! RedisModule_GetApi function table.
use super::*;

extern "C" fn rm_get_api(_name: *const c_char, _out: *mut *mut c_void) -> c_int {
    1
}

pub fn lookup(name: &str) -> Option<*mut c_void> {
    macro_rules! api {
        ($n:literal, $f:expr) => {
            if name == concat!("RedisModule_", $n) {
                return Some($f as *const () as *mut c_void);
            }
        };
    }
    api!("Alloc", rm_alloc);
    api!("TryAlloc", rm_try_alloc);
    api!("Realloc", rm_realloc);
    api!("TryRealloc", rm_try_realloc);
    api!("Calloc", rm_calloc);
    api!("TryCalloc", rm_try_calloc);
    api!("Free", rm_free);
    api!("Strdup", rm_strdup);
    api!("PoolAlloc", rm_pool_alloc);
    api!("AutoMemory", rm_auto_memory);
    api!("AutoMemoryAdd", rm_auto_memory_add);
    api!("AutoMemoryBucket", rm_auto_memory_bucket);
    api!("GetApi", rm_get_api);
    api!("SetModuleAttribs", rm_set_module_attribs);
    api!("IsModuleNameBusy", rm_is_module_name_busy);
    api!("CreateCommand", rm_create_command);
    api!("GetCommand", rm_get_command);
    api!("CreateSubcommand", rm_create_subcommand);
    api!("SetCommandInfo", rm_set_command_info);
    api!("SetCommandACLCategories", rm_set_command_acl_categories);
    api!("AddACLCategory", rm_add_acl_category);
    api!("WrongArity", rm_wrong_arity);
    api!("CreateString", rm_create_string);
    api!("CreateStringFromLongLong", rm_create_string_from_longlong);
    api!("CreateStringFromULongLong", rm_create_string_from_ulonglong);
    api!("CreateStringFromDouble", rm_create_string_from_double);
    api!(
        "CreateStringFromLongDouble",
        rm_create_string_from_longdouble
    );
    api!("CreateStringFromString", rm_create_string_from_string);
    api!("CreateStringFromStreamID", rm_create_string_from_streamid);
    api!("CreateStringFromCallReply", rm_create_string_from_callreply);
    api!("CreateStringPrintf", redix_shim_create_string_printf);
    api!("FreeString", rm_free_string);
    api!("RetainString", rm_retain_string);
    api!("HoldString", rm_hold_string);
    api!("StringPtrLen", rm_string_ptr_len);
    api!("StringToLongLong", rm_string_to_longlong);
    api!("StringToULongLong", rm_string_to_ulonglong);
    api!("StringToDouble", rm_string_to_double);
    api!("StringToLongDouble", rm_string_to_longdouble);
    api!("StringToStreamID", rm_string_to_streamid);
    api!("StringAppendBuffer", rm_string_append_buffer);
    api!("ReplyWithLongLong", rm_reply_longlong);
    api!("ReplyWithError", rm_reply_error);
    api!("ReplyWithErrorFormat", redix_shim_reply_error_format);
    api!("ReplyWithSimpleString", rm_reply_simple_string);
    api!("ReplyWithStringBuffer", rm_reply_string_buffer);
    api!("ReplyWithCString", rm_reply_cstring);
    api!("ReplyWithString", rm_reply_string);
    api!("ReplyWithEmptyString", rm_reply_empty_string);
    api!("ReplyWithVerbatimString", rm_reply_verbatim_string);
    api!("ReplyWithVerbatimStringType", rm_reply_verbatim_string_type);
    api!("ReplyWithNull", rm_reply_null);
    api!("ReplyWithNullArray", rm_reply_null_array);
    api!("ReplyWithEmptyArray", rm_reply_empty_array);
    api!("ReplyWithBool", rm_reply_bool);
    api!("ReplyWithDouble", rm_reply_double);
    api!("ReplyWithLongDouble", rm_reply_longdouble);
    api!("ReplyWithBigNumber", rm_reply_big_number);
    api!("ReplyWithArray", rm_reply_with_array);
    api!("ReplyWithMap", rm_reply_with_map);
    api!("ReplyWithSet", rm_reply_with_set);
    api!("ReplyWithAttribute", rm_reply_with_attribute);
    api!("ReplySetArrayLength", rm_reply_set_array_length);
    api!("ReplySetMapLength", rm_reply_set_map_length);
    api!("ReplySetSetLength", rm_reply_set_set_length);
    api!("ReplySetAttributeLength", rm_reply_set_attribute_length);
    api!("ReplySetPushLength", rm_reply_set_push_length);
    api!("ReplyWithCallReply", rm_reply_with_call_reply);
    api!("ResetReplyBuffer", rm_reset_reply_buffer);
    api!("ReplyWithBufferedReply", rm_reply_with_buffered_reply);
    api!("Call", redix_shim_call);
    api!("FreeCallReply", rm_free_call_reply);
    api!("CallReplyType", rm_call_reply_type);
    api!("CallReplyInteger", rm_call_reply_integer);
    api!("CallReplyDouble", rm_call_reply_double);
    api!("CallReplyBool", rm_call_reply_bool);
    api!("CallReplyStringPtr", rm_call_reply_string_ptr);
    api!("CallReplyBigNumber", rm_call_reply_big_number);
    api!("CallReplyVerbatim", rm_call_reply_verbatim);
    api!("CallReplyLength", rm_call_reply_length);
    api!("CallReplyArrayElement", rm_call_reply_array_element);
    api!("CallReplySetElement", rm_call_reply_set_element);
    api!("CallReplyMapElement", rm_call_reply_map_element);
    api!("CallReplyAttributeElement", rm_call_reply_attribute_element);
    api!("CallReplyAttribute", rm_call_reply_attribute);
    api!("CallReplyProto", rm_call_reply_proto);
    api!("GetSelectedDb", rm_get_selected_db);
    api!("SelectDb", rm_select_db);
    api!("GetContextFlags", rm_get_context_flags);
    api!("GetClientId", rm_get_client_id);
    api!("GetServerVersion", rm_get_server_version);
    api!("GetCurrentCommandName", rm_get_current_command_name);
    api!("SetModuleOptions", rm_set_module_options);
    api!("AvoidReplicaTraffic", rm_noop_int);
    api!("SendChildHeartbeat", rm_noop_void);
    api!("ExitFromChild", rm_noop_int);
    api!("KillForkChild", rm_noop_int);
    api!("Fork", rm_noop_int);
    api!("RedactClientCommandArgument", rm_noop_int);
    api!("GetClientCertificate", rm_noop_ptr);
    api!("GetModuleOptionsAll", rm_get_module_options_all);
    api!("SignalModifiedKey", rm_signal_modified_key);
    api!("ReplicateVerbatim", rm_replicate_verbatim);
    api!("SubscribeToKeyspaceEvents", rm_subscribe_keyspace_events);
    api!("NotifyKeyspaceEvent", rm_notify_keyspace_event);
    api!(
        "NotifyKeyspaceEventWithSubkeys",
        rm_notify_keyspace_event_with_subkeys
    );
    api!("GetNotifyKeyspaceEvents", rm_get_notify_keyspace_events);
    api!("GetMyClusterID", rm_get_my_cluster_id);
    api!("GetClusterSize", rm_get_cluster_size);
    api!("GetRandomBytes", rm_get_random_bytes);
    api!("GetRandomHexChars", rm_get_random_hex_chars);
    api!("IsKeysPositionRequest", rm_is_keys_position_request);
    api!("KeyAtPos", rm_key_at_pos);
    api!("KeyAtPosWithFlags", rm_key_at_pos_with_flags);
    api!("Log", redix_shim_log);
    api!("LogIOError", redix_shim_log_io_error);
    api!("StringCompare", rm_string_compare);
    api!("TrimStringAllocation", rm_trim_string_allocation);
    api!("MallocSize", rm_malloc_size);
    api!("MallocUsableSize", rm_malloc_usable_size);
    api!("MallocSizeString", rm_malloc_size_string);
    api!("MallocSizeDict", rm_malloc_size_dict);
    api!("GetDbIdFromModuleKey", rm_get_db_id_from_module_key);
    api!("GetKeyNameFromModuleKey", rm_get_key_name_from_module_key);
    api!("HashFieldMinExpire", rm_hash_field_min_expire);
    api!("DbSize", rm_dbsize);
    api!("RandomKey", rm_random_key);
    api!("PublishMessage", rm_publish_message);
    api!("PublishMessageShard", rm_publish_message);
    api!("GetUsedMemoryRatio", rm_get_used_memory_ratio);
    api!("GetUsedMemoryRatioEstimate", rm_get_used_memory_ratio);
    api!("GetContextFlagsAll", rm_get_context_flags_all);
    api!(
        "GetKeyspaceNotificationFlagsAll",
        rm_get_keyspace_notification_flags_all
    );
    api!("GetClientNameById", rm_get_client_name_by_id);
    api!("SetClientNameById", rm_set_client_name_by_id);
    api!("GetClientUserNameById", rm_get_client_user_name_by_id);
    api!(
        "DeauthenticateAndCloseClient",
        rm_deauthenticate_and_close_client
    );
    api!("GetLRU", rm_get_lru);
    api!("SetLRU", rm_set_lru);
    api!("GetLFU", rm_get_lfu);
    api!("SetLFU", rm_set_lfu);
    api!("Replicate", redix_shim_replicate);
    api!("GetCurrentUserName", rm_get_current_user_name);
    api!("GetContextUser", rm_get_context_user);
    api!("SetContextUser", rm_set_context_user);
    api!("LoadConfigs", rm_load_configs);
    api!("RegisterStringConfig", keys::rm_register_string_config);
    api!("RegisterNumericConfig", keys::rm_register_numeric_config);
    api!("RegisterBoolConfig", keys::rm_register_bool_config);
    api!("RegisterEnumConfig", keys::rm_register_enum_config);
    keys::lookup_keys(name)
}

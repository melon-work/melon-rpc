use melon_protocol::ErrorCode;

#[test]
fn test_error_code_values() {
    assert_eq!(ErrorCode::ParseError as i64, -32700);
    assert_eq!(ErrorCode::InvalidRequest as i64, -32600);
    assert_eq!(ErrorCode::MethodNotFound as i64, -32601);
    assert_eq!(ErrorCode::InvalidParams as i64, -32602);
    assert_eq!(ErrorCode::InternalError as i64, -32603);
    assert_eq!(ErrorCode::TargetNotFound as i64, -32001);
    assert_eq!(ErrorCode::TargetNotActive as i64, -32002);
    assert_eq!(ErrorCode::PermissionDenied as i64, -32003);
    assert_eq!(ErrorCode::Timeout as i64, -32004);
    assert_eq!(ErrorCode::TargetBusy as i64, -32010);
    assert_eq!(ErrorCode::CallerNotIdentified as i64, -32030);
    assert_eq!(ErrorCode::NotAuthorized as i64, -32040);
}

#[test]
fn test_error_code_value_method() {
    assert_eq!(ErrorCode::ParseError.value(), -32700);
    assert_eq!(ErrorCode::TargetBusy.value(), -32010);
    assert_eq!(ErrorCode::NotAuthorized.value(), -32040);
}

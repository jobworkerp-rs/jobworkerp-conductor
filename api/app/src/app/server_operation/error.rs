//! Errors of the server operations. They reuse the error type of the other
//! apps; the constructors here keep the wording in one place.

use crate::app::server_operation::model::FunctionKind;
use anyhow::anyhow;
use infra::error::UiEventHandlerError;

pub(crate) fn not_found(message: String) -> anyhow::Error {
    anyhow!(UiEventHandlerError::NotFound(message))
}

/// The same words wherever a caller names a server that does not exist.
pub(crate) fn not_registered(server: &str) -> anyhow::Error {
    not_found(format!("server '{server}' is not registered"))
}

pub(crate) fn invalid_argument(message: String) -> anyhow::Error {
    anyhow!(UiEventHandlerError::InvalidArgument(message))
}

pub(crate) fn failed_precondition(message: String) -> anyhow::Error {
    anyhow!(UiEventHandlerError::FailedPrecondition(message))
}

pub(crate) fn runtime_error(message: String) -> anyhow::Error {
    anyhow!(UiEventHandlerError::RuntimeError(message))
}

/// `action` failed on `server` for `cause`, keeping the cause's own message.
pub(super) fn remote_error(
    server: &str,
    action: &str,
    cause: impl std::fmt::Display,
) -> anyhow::Error {
    runtime_error(format!("{action} failed on server '{server}': {cause}"))
}

/// A gRPC status as a cause for [`remote_error`].
pub(super) fn status_cause(status: &tonic::Status) -> String {
    format!("{} ({:?})", status.message(), status.code())
}

pub(super) fn no_such_function(server: &str, kind: FunctionKind, name: &str) -> anyhow::Error {
    not_found(format!(
        "server '{server}' has no {} named '{name}'",
        kind.label()
    ))
}

/// The message of an error of this app without the wrapping of its error
/// type, for showing to the caller as is.
pub fn error_message(error: &anyhow::Error) -> String {
    match error.downcast_ref::<UiEventHandlerError>() {
        Some(
            UiEventHandlerError::RuntimeError(message)
            | UiEventHandlerError::NotFound(message)
            | UiEventHandlerError::InvalidArgument(message)
            | UiEventHandlerError::FailedPrecondition(message)
            | UiEventHandlerError::ParseError(message),
        ) => message.clone(),
        _ => format!("{error:#}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_message_of_an_app_error_is_shown_without_its_type() {
        assert_eq!(error_message(&not_found("gone".to_string())), "gone");
        assert_eq!(error_message(&invalid_argument("bad".to_string())), "bad");
        assert_eq!(
            error_message(&remote_error("a", "the call", "boom")),
            "the call failed on server 'a': boom"
        );
        assert_eq!(
            error_message(&no_such_function("a", FunctionKind::Worker, "w")),
            "server 'a' has no worker named 'w'"
        );
        assert_eq!(error_message(&anyhow!("plain")), "plain");
    }
}

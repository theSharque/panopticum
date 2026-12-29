package com.panopticum.core.error;

public class ConnectionUnavailableException extends RuntimeException {

    public ConnectionUnavailableException() {
        super(ErrorKeys.CONNECTION_NOT_AVAILABLE);
    }

    public ConnectionUnavailableException(Throwable cause) {
        super(ErrorKeys.CONNECTION_NOT_AVAILABLE, cause);
    }
}

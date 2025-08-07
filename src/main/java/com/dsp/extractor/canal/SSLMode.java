package com.dsp.extractor.canal;

public interface SSLMode {
    /**
     * Establish an unencrypted connection.
     */
    String DISABLED = "0";
    /**
     * Establish a secure (encrypted) connection if the server supports secure
     * connections.
     * Fall back to an unencrypted connection otherwise.
     */
    String PREFERRED = "1";

    /**
     * Establish a secure connection if the server supports secure connections.
     * The connection attempt fails if a secure connection cannot be established.
     */
    String REQUIRED = "2";
    /**
     * Like REQUIRED, but additionally verify the server TLS certificate against the
     * configured Certificate Authority
     * (CA) certificates. The connection attempt fails if no valid matching CA
     * certificates are found.
     */
    String VERIFY_CA = "3";
    /**
     * Like VERIFY_CA, but additionally verify that the server certificate matches
     * the host to which the connection is
     * attempted.
     */
    String VERIFY_IDENTITY = "4";
}

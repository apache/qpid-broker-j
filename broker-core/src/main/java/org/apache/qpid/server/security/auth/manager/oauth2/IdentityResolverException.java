/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.qpid.server.security.auth.manager.oauth2;

import java.io.Serial;
import java.util.Objects;

public class IdentityResolverException extends Exception
{
    @Serial
    private static final long serialVersionUID = 1L;

    public enum Reason
    {
        HTTP_ERROR,
        INVALID_RESPONSE,
        MISSING_IDENTITY,
        UNKNOWN
    }

    private final Reason _reason;
    private final Integer _httpStatus;

    public IdentityResolverException(final String message)
    {
        super(message);
        _reason = Reason.UNKNOWN;
        _httpStatus = null;
    }

    public IdentityResolverException(final String message, final Throwable cause)
    {
        this(message, Reason.UNKNOWN, null, cause);
    }

    public IdentityResolverException(final Throwable cause)
    {
        this("Identity resolver failed", cause);
    }

    public IdentityResolverException(final String message, final Reason reason, final Integer httpStatus)
    {
        this(message, reason, httpStatus, null);
    }

    public IdentityResolverException(final String message,
                                     final Reason reason,
                                     final Integer httpStatus,
                                     final Throwable cause)
    {
        super(message, cause);
        _reason = Objects.requireNonNull(reason, "Reason must not be null");
        _httpStatus = httpStatus;
    }

    public Reason getReason()
    {
        return _reason;
    }

    /** Returns the HTTP status, or null if unknown. */
    public Integer getHttpStatus()
    {
        return _httpStatus;
    }
}

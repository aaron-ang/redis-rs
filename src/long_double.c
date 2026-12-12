/*
 * Redis' long double arithmetic for INCRBYFLOAT and INCREX's BYFLOAT, and
 * its reading of a timeout in seconds, as BLPOP's.
 *
 * Redis adds, compares and formats these values as C long double, which is
 * 80-bit extended on x86_64 and 128-bit quad on aarch64 Linux. Stable Rust
 * has neither, so the arithmetic stays here and only strings cross into
 * Rust: each helper takes the values as Redis received them and writes its
 * results, formatted, into buffers of MAX_LONG_DOUBLE_CHARS bytes. Nothing
 * here allocates. Argument parsing, replies, type checks and propagation
 * stay in Rust.
 *
 * string2ld and ld2string are copied from Redis 8.12's src/util.c, made
 * static and otherwise unchanged except for one marked cast, under its
 * licence:
 *
 * Copyright (c) 2009-current, Redis Ltd.
 * Copyright (c) 2012, Twitter, Inc.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *   * Redistributions of source code must retain the above copyright notice,
 *     this list of conditions and the following disclaimer.
 *   * Redistributions in binary form must reproduce the above copyright
 *     notice, this list of conditions and the following disclaimer in the
 *     documentation and/or other materials provided with the distribution.
 *   * Neither the name of Redis nor the names of its contributors may be used
 *     to endorse or promote products derived from this software without
 *     specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */

#include <ctype.h>
#include <errno.h>
#include <float.h>
#include <limits.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* As Redis' src/util.h. */
#define MAX_LONG_DOUBLE_CHARS 5*1024

typedef enum {
    LD_STR_AUTO,     /* %.17Lg */
    LD_STR_HUMAN,    /* %.17Lf + Trimming of trailing zeros */
    LD_STR_HEX       /* %La */
} ld2string_mode;

/* What a helper did. Rust mirrors these values in src/long_double.rs. */
typedef enum {
    LD_OK = 0,
    /* The key's value is not a valid float. */
    LD_INVALID_VALUE = 1,
    /* The increment is not a valid float. */
    LD_INVALID_INCREMENT = 2,
    /* The result is NaN or infinite (INCRBYFLOAT). */
    LD_NAN_OR_INFINITY = 3,
    /* BYFLOAT's increment is infinite. */
    LD_INFINITE_INCREMENT = 4,
    /* LBOUND, or UBOUND, is not a valid float. */
    LD_INVALID_LBOUND = 5,
    LD_INVALID_UBOUND = 6,
    /* LBOUND is greater than UBOUND. */
    LD_BOUNDS_CROSSED = 7,
    /* The key's value is infinite (INCREX). */
    LD_INFINITE_VALUE = 8,
    /* The result is out of bounds without SATURATE: the outputs hold the
     * current value and an increment of 0. */
    LD_REJECTED = 9,
    /* The increment applied is infinite (INCREX with SATURATE). */
    LD_INFINITE_DELTA = 10,
    /* A result did not fit its buffer. */
    LD_FORMAT_FAILED = 11
} ld_status;

/* Convert a string into a double. Returns 1 if the string could be parsed
 * into a (non-overflowing) double, 0 otherwise. The value will be set to
 * the parsed value when appropriate.
 *
 * Note that this function demands that the string strictly represents
 * a double: no spaces or other characters before or after the string
 * representing the number are accepted. */
static int string2ld(const char *s, size_t slen, long double *dp) {
    char buf[MAX_LONG_DOUBLE_CHARS];
    long double value;
    char *eptr;

    if (slen == 0 || slen >= sizeof(buf)) return 0;
    memcpy(buf,s,slen);
    buf[slen] = '\0';

    errno = 0;
    value = strtold(buf, &eptr);
    /* Deviates from util.c: the cast avoids UB in isspace for a negative char. */
    if (isspace((unsigned char)buf[0]) || eptr[0] != '\0' ||
        (size_t)(eptr-buf) != slen ||
        (errno == ERANGE &&
            (value == HUGE_VAL || value == -HUGE_VAL || fpclassify(value) == FP_ZERO)) ||
        errno == EINVAL ||
        isnan(value))
        return 0;

    if (dp) *dp = value;
    return 1;
}

/* Create a string object from a long double.
 * If mode is humanfriendly it does not use exponential format and trims trailing
 * zeroes at the end (may result in loss of precision).
 * If mode is default exp format is used and the output of snprintf()
 * is not modified (may result in loss of precision).
 * If mode is hex hexadecimal format is used (no loss of precision)
 *
 * The function returns the length of the string or zero if there was not
 * enough buffer room to store it. */
static int ld2string(char *buf, size_t len, long double value, ld2string_mode mode) {
    size_t l = 0;

    if (isinf(value)) {
        /* Libc in odd systems (Hi Solaris!) will format infinite in a
         * different way, so better to handle it in an explicit way. */
        if (len < 5) goto err; /* No room. 5 is "-inf\0" */
        if (value > 0) {
            memcpy(buf,"inf",3);
            l = 3;
        } else {
            memcpy(buf,"-inf",4);
            l = 4;
        }
    } else if (isnan(value)) {
        /* Libc in some systems will format nan in a different way,
         * like nan, -nan, NAN, nan(char-sequence).
         * So we normalize it and create a single nan form in an explicit way. */
        if (len < 4) goto err; /* No room. 4 is "nan\0" */
        memcpy(buf, "nan", 3);
        l = 3;
    } else {
        switch (mode) {
        case LD_STR_AUTO:
            l = snprintf(buf,len,"%.17Lg",value);
            if (l+1 > len) goto err;; /* No room. */
            break;
        case LD_STR_HEX:
            l = snprintf(buf,len,"%La",value);
            if (l+1 > len) goto err; /* No room. */
            break;
        case LD_STR_HUMAN:
            /* We use 17 digits precision since with 128 bit floats that precision
             * after rounding is able to represent most small decimal numbers in a
             * way that is "non surprising" for the user (that is, most small
             * decimal numbers will be represented in a way that when converted
             * back into a string are exactly the same as what the user typed.) */
            l = snprintf(buf,len,"%.17Lf",value);
            if (l+1 > len) goto err; /* No room. */
            /* Now remove trailing zeroes after the '.' */
            if (strchr(buf,'.') != NULL) {
                char *p = buf+l-1;
                while(*p == '0') {
                    p--;
                    l--;
                }
                if (*p == '.') l--;
            }
            if (l == 2 && buf[0] == '-' && buf[1] == '0') {
                buf[0] = '0';
                l = 1;
            }
            break;
        default: goto err; /* Invalid mode. */
        }
    }
    buf[l] = '\0';
    return l;
err:
    /* force add Null termination */
    if (len > 0)
        buf[0] = '\0';
    return 0;
}

/* Format value as Redis' createStringObjectFromLongDouble(value, 1) and
 * addReplyHumanLongDouble do, into out, of MAX_LONG_DOUBLE_CHARS bytes. */
static int format_human(long double value, char *out, size_t *out_len) {
    int len = ld2string(out, MAX_LONG_DOUBLE_CHARS, value, LD_STR_HUMAN);
    if (len == 0) return 0;
    *out_len = (size_t)len;
    return 1;
}

/* Read s as Redis' getLongDoubleFromObject reads a string object, a missing
 * key (s is NULL) counting as 0. */
static int read_value(const char *s, size_t len, long double *value) {
    if (s == NULL) {
        *value = 0;
        return 1;
    }
    return string2ld(s, len, value);
}

/* INCRBYFLOAT: add incr to value, as Redis' incrbyfloatCommand in
 * src/t_string.c, with its checks in the same order. value is NULL for a
 * missing key. The sum, formatted, goes into out. */
ld_status redis_rs_incrbyfloat(const char *value, size_t value_len,
                               const char *incr, size_t incr_len,
                               char *out, size_t *out_len) {
    long double current, increment;

    if (!read_value(value, value_len, &current)) return LD_INVALID_VALUE;
    if (!string2ld(incr, incr_len, &increment)) return LD_INVALID_INCREMENT;
    current += increment;
    if (isnan(current) || isinf(current)) return LD_NAN_OR_INFINITY;
    if (!format_human(current, out, out_len)) return LD_FORMAT_FAILED;
    return LD_OK;
}

/* Check INCREX's float arguments, as Redis' parseIncrExArgumentsOrReply in
 * src/t_string.c does once BYFLOAT is given, in its order: BYFLOAT's
 * increment (incr), then LBOUND (lb) and UBOUND (ub), then whether they
 * cross. Any of them may be NULL, if not given: Redis checks the
 * increment as it reads it, and the bounds after reading every option. */
ld_status redis_rs_increx_float_args(const char *incr, size_t incr_len,
                                     const char *lb, size_t lb_len,
                                     const char *ub, size_t ub_len) {
    long double increment, lower = -LDBL_MAX, upper = LDBL_MAX;

    if (incr != NULL) {
        if (!string2ld(incr, incr_len, &increment)) return LD_INVALID_INCREMENT;
        if (isinf(increment)) return LD_INFINITE_INCREMENT;
    }
    if (lb != NULL && !string2ld(lb, lb_len, &lower)) return LD_INVALID_LBOUND;
    if (ub != NULL && !string2ld(ub, ub_len, &upper)) return LD_INVALID_UBOUND;
    if (lower > upper) return LD_BOUNDS_CROSSED;
    return LD_OK;
}

/* INCREX ... BYFLOAT incr: add incr to value within [lb, ub], as the
 * BYFLOAT branch of Redis' increxCommand in src/t_string.c, with its checks
 * in the same order. The arguments have passed redis_rs_increx_float_args.
 * value is NULL for a missing key, and lb and ub NULL if not given. The new
 * value and the increment applied, formatted, go into out_value and
 * out_delta; with LD_REJECTED, the current value and 0. */
ld_status redis_rs_increx_float(const char *value, size_t value_len,
                                const char *incr, size_t incr_len,
                                const char *lb, size_t lb_len,
                                const char *ub, size_t ub_len,
                                int saturate,
                                char *out_value, size_t *out_value_len,
                                char *out_delta, size_t *out_delta_len) {
    long double current, old, increment, delta;
    long double lower = -LDBL_MAX, upper = LDBL_MAX;

    if (!string2ld(incr, incr_len, &increment)) return LD_INVALID_INCREMENT;
    if (lb != NULL && !string2ld(lb, lb_len, &lower)) return LD_INVALID_LBOUND;
    if (ub != NULL && !string2ld(ub, ub_len, &upper)) return LD_INVALID_UBOUND;

    if (!read_value(value, value_len, &current)) return LD_INVALID_VALUE;
    if (isinf(current)) return LD_INFINITE_VALUE;

    old = current;
    current += increment;
    int overflow = isinf(current);
    if (overflow || current > upper || current < lower) {
        if (!saturate) {
            if (!format_human(old, out_value, out_value_len) ||
                !format_human(0, out_delta, out_delta_len))
                return LD_FORMAT_FAILED;
            return LD_REJECTED;
        }
        if (overflow)
            current = (increment >= 0) ? upper : lower;
        else
            current = current > upper ? upper : lower;
    }

    delta = current - old;
    if (isinf(delta)) return LD_INFINITE_DELTA;

    if (!format_human(current, out_value, out_value_len) ||
        !format_human(delta, out_delta, out_delta_len))
        return LD_FORMAT_FAILED;
    return LD_OK;
}

/* A timeout in seconds, as Redis' getTimeoutFromObjectOrReply reads one
 * with UNIT_SECONDS, up to adding the current time: the milliseconds,
 * rounded up, go into ms. Returns 0, or 1 if s is not a float, or 2 if the
 * milliseconds are past LLONG_MAX. */
int redis_rs_timeout_seconds_ms(const char *s, size_t len, long long *ms) {
    long double ftval;
    if (!string2ld(s, len, &ftval)) return 1;
    ftval *= 1000.0;  /* seconds => millisec */
    if (ftval > (long double)LLONG_MAX) return 2;
    /* Redis casts any value, which C leaves undefined below LLONG_MIN;
     * the reference builds saturate there, as this does. */
    if (ftval < (long double)LLONG_MIN) {
        *ms = LLONG_MIN;
        return 0;
    }
    *ms = (long long) ceill(ftval);
    return 0;
}

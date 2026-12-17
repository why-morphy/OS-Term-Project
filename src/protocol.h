#ifndef SOC3010_PROTOCOL_H
#define SOC3010_PROTOCOL_H
#define LINE_LIMIT 8192 /* bytes excluding LF */
#define P_SUBMIT "SUBMIT"
#define P_STATUS "STATUS"
#define P_FETCH "FETCH"
#define P_CANCEL "CANCEL"
#define P_DATA "DATA"
#define P_ERROR "ERROR"
#define P_WORKER "WORKER"
#define P_READY "READY"
#define P_RUN "RUN"
#define P_STOP "STOP"
#define P_CHUNK "CHUNK"
#define P_RESULT "RESULT"
#define CHUNK_BYTES 2048
#define S_QUEUED "QUEUED"
#define S_RUNNING "RUNNING"
#define S_DONE "DONE"
#define S_TIMEOUT "KILLED TIMEOUT"
#define S_SIGNAL "KILLED SIGNAL"
#define S_CANCELLED "CANCELLED"
#define S_UNKNOWN "UNKNOWN"
#define S_FINISHED "ALREADY FINISHED"
#define S_PENDING "NOT FINISHED"
#endif

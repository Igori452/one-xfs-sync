#pragma once

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

uint16_t net_htons(uint16_t val);
uint16_t net_ntohs(uint16_t val);
uint64_t net_htonll(uint64_t val);
uint64_t net_ntohll(uint64_t val);

#ifdef __cplusplus
}
#endif
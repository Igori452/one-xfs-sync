#include "one-xfs-sync/utils/net_endian.h"

#include <arpa/inet.h>
#include <endian.h>

uint16_t net_htons(uint16_t val) { return htons(val); }
uint16_t net_ntohs(uint16_t val) { return ntohs(val); }
uint64_t net_htonll(uint64_t val){ return htobe64(val); }
uint64_t net_ntohll(uint64_t val){ return be64toh(val); }
/* Minimal MQTT 3.1.1 client framing: QoS 0 only, no TLS.  Not thread safe: callers serialise writes. */
#ifndef MQTT_H
#define MQTT_H
#include <stddef.h>

#define MQ_MAX_PACKET (128 * 1024)

enum { MQ_CONNACK = 2, MQ_PUBLISH = 3, MQ_SUBACK = 9, MQ_PINGRESP = 13 };

struct mq_pkt { int type, flags; unsigned char *body; size_t len; };

/* will_topic may be NULL.  user/pass may be NULL.  0 or -1 */
int mq_connect(int fd, const char *cid, int keepalive, const char *user, const char *pass,
               const char *will_topic, const char *will_msg);
int mq_publish(int fd, const char *topic, const void *payload, size_t len, int retain);
int mq_subscribe(int fd, int id, const char *topic);
int mq_ping(int fd);

/* buf: MQ_MAX_PACKET bytes owned by the caller (pkt.body points into it).
 * 1 = packet read, 0 = receive timeout with nothing read, -1 = closed, error or oversize */
int mq_read(int fd, unsigned char *buf, struct mq_pkt *pkt);

/* PUBLISH (QoS 0) taken apart: topic copied and terminated, payload points into the packet.  0 or -1 */
int mq_parse_publish(const struct mq_pkt *p, char *topic, size_t tsz, const unsigned char **pl, size_t *pl_len);
#endif

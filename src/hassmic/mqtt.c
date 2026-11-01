/* Minimal MQTT 3.1.1 client framing (mqtt.h). */
#include <errno.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include "mqtt.h"

static int wr_all(int fd, const void *b, size_t n)
{
    const unsigned char *p = b;
    while (n) {
        ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
        if (w < 0) { if (errno == EINTR) continue; return -1; }
        p += w; n -= (size_t)w;
    }
    return 0;
}

/* first: a timeout before any byte is not an error (returns 0); inside a packet, 3 timeouts in a row are */
static int rd_all(int fd, unsigned char *b, size_t n, int first)
{
    size_t got = 0; int stalls = 0;
    while (got < n) {
        ssize_t r = recv(fd, b + got, n - got, 0);
        if (r > 0) { got += (size_t)r; stalls = 0; continue; }
        if (r == 0) return -1;
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (first && got == 0) return 0;
            if (++stalls >= 3) return -1;
            continue;
        }
        return -1;
    }
    return 1;
}

static size_t put_rl(unsigned char *o, size_t len)
{
    size_t n = 0;
    do { unsigned char d = len % 128; len /= 128; if (len) d |= 0x80; o[n++] = d; } while (len);
    return n;
}

static size_t put_str(unsigned char *o, const char *s, size_t n)
{
    o[0] = (unsigned char)(n >> 8); o[1] = (unsigned char)n;
    memcpy(o + 2, s, n);
    return n + 2;
}

int mq_connect(int fd, const char *cid, int keepalive, const char *user, const char *pass,
               const char *will_topic, const char *will_msg)
{
    unsigned char pkt[1024], *p = pkt + 5, hdr[5];      /* body built after 5 spare bytes for the fixed header */
    size_t cl = strlen(cid), ul = user ? strlen(user) : 0, pl = pass ? strlen(pass) : 0;
    size_t wtl = will_topic ? strlen(will_topic) : 0, wml = will_msg ? strlen(will_msg) : 0;
    if (cl + ul + pl + wtl + wml + 64 > sizeof pkt - 5) return -1;
    unsigned char flags = 0x02;                         /* clean session */
    if (will_topic) flags |= 0x04 | 0x20;               /* will, retained, QoS 0 */
    if (user) flags |= 0x80;
    if (pass) flags |= 0x40;
    p += put_str(p, "MQTT", 4);
    *p++ = 4; *p++ = flags; *p++ = (unsigned char)(keepalive >> 8); *p++ = (unsigned char)keepalive;
    p += put_str(p, cid, cl);
    if (will_topic) { p += put_str(p, will_topic, wtl); p += put_str(p, will_msg ? will_msg : "", wml); }
    if (user) p += put_str(p, user, ul);
    if (pass) p += put_str(p, pass, pl);
    size_t body = (size_t)(p - (pkt + 5)), hn;
    hdr[0] = 0x10; hn = 1 + put_rl(hdr + 1, body);
    memmove(pkt + 5 - hn, hdr, hn);
    return wr_all(fd, pkt + 5 - hn, hn + body);
}

int mq_publish(int fd, const char *topic, const void *payload, size_t len, int retain)
{
    unsigned char hdr[8], tl[2]; size_t tn = strlen(topic), hn = 1;
    if (tn > 65535) return -1;
    hdr[0] = (unsigned char)(0x30 | (retain ? 1 : 0));
    hn += put_rl(hdr + 1, 2 + tn + len);
    tl[0] = (unsigned char)(tn >> 8); tl[1] = (unsigned char)tn;
    if (wr_all(fd, hdr, hn) || wr_all(fd, tl, 2) || wr_all(fd, topic, tn)) return -1;
    return len ? wr_all(fd, payload, len) : 0;
}

int mq_subscribe(int fd, int id, const char *topic)
{
    unsigned char pkt[512]; size_t tn = strlen(topic);
    if (tn > 120) return -1;
    pkt[0] = 0x82; pkt[1] = (unsigned char)(2 + 2 + tn + 1);
    pkt[2] = (unsigned char)(id >> 8); pkt[3] = (unsigned char)id;
    put_str(pkt + 4, topic, tn);
    pkt[4 + 2 + tn] = 0;                                /* QoS 0 */
    return wr_all(fd, pkt, 4 + 2 + tn + 1);
}

int mq_ping(int fd) { static const unsigned char p[2] = { 0xC0, 0 }; return wr_all(fd, p, 2); }

int mq_read(int fd, unsigned char *buf, struct mq_pkt *pkt)
{
    unsigned char b; size_t len = 0, mul = 1; int r, i;
    if ((r = rd_all(fd, &b, 1, 1)) <= 0) return r;
    pkt->type = b >> 4; pkt->flags = b & 15;
    for (i = 0; i < 4; i++) {
        unsigned char d;
        if (rd_all(fd, &d, 1, 0) < 0) return -1;
        len += (size_t)(d & 127) * mul; mul *= 128;
        if (!(d & 128)) break;
    }
    if (i == 4 || len > MQ_MAX_PACKET) return -1;
    if (len && rd_all(fd, buf, len, 0) < 0) return -1;
    pkt->body = buf; pkt->len = len;
    return 1;
}

int mq_parse_publish(const struct mq_pkt *p, char *topic, size_t tsz, const unsigned char **pl, size_t *pl_len)
{
    size_t tn, off = 2;
    if (p->len < 2) return -1;
    tn = ((size_t)p->body[0] << 8) | p->body[1];
    if (off + tn > p->len || tn >= tsz) return -1;
    memcpy(topic, p->body + off, tn); topic[tn] = 0; off += tn;
    if ((p->flags >> 1) & 3) { if (off + 2 > p->len) return -1; off += 2; }   /* packet id of QoS 1/2: unused */
    *pl = p->body + off; *pl_len = p->len - off;
    return 0;
}

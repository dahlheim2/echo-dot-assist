/* MQTT backend: instead of Home Assistant connecting to the Echo, the Echo connects to a broker and talks there.
 *
 *   <prefix>/<node>/online           retained "1" while connected, "0" (the will) when the link is gone
 *   <prefix>/<node>/info             retained JSON: model, version, name
 *   <prefix>/<node>/state/volume     retained 0..100            <prefix>/<node>/state/mute   retained 0|1
 *   <prefix>/<node>/event/run        start | stop | cancel | end | played
 *   <prefix>/<node>/event/wake|button|sound   the event's name
 *   <prefix>/<node>/audio/in         mic audio, 16 kHz mono s16le, from event/run "start" until the run ends
 *   <prefix>/<node>/cmd/thinking     the server has the request: mic off, ring shows thinking
 *   <prefix>/<node>/cmd/tts/begin    optional JSON {"rate":22050,"channels":1}; then cmd/tts/data (raw s16le chunks,
 *                                    at most 100 kB each), then cmd/tts/end
 *   <prefix>/<node>/cmd/error | cmd/no_speech | cmd/volume 0..100 | cmd/mute 0|1 | cmd/identify
 *   <prefix>/<node>/cmd/time         "<epoch seconds> [POSIX TZ]", e.g. "1793709839 MST7MDT,M3.2.0,M11.1.0": the Echo's clock
 *                                    (nothing else sets it: Amazon's time servers are blocked); publish it now and then.
 *                                    Whoever can publish to the broker can move the clock, so keep the broker's access closed.
 * Launch: hassmic -P mqtt -M [user[:pass]@]host[:port]   (hassmic.conf: PROTO=mqtt, ARGS="-M host"; topic prefix: -N) */
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/time.h>
#include "board.h"
#include "clock.h"
#include "core.h"
#include "mqtt.h"
#include "net.h"

const char *core_mqtt_broker;                   /* -M */
const char *core_mqtt_prefix = "hal/echo";      /* -N */

#define KEEPALIVE 30
#define TTS_RATE 22050

static int sock = -1;
static pthread_mutex_t wlock = PTHREAD_MUTEX_INITIALIZER;   /* the socket's writes; taken after core_lock, never before */
static char base[128], user[256], pass[256], host[256], port[8] = "1883";

static void pub(const char *sub, const void *pl, size_t n, int retain)
{
    char t[192];
    snprintf(t, sizeof t, "%s/%s", base, sub);
    pthread_mutex_lock(&wlock);
    if (sock >= 0 && mq_publish(sock, t, pl, n, retain) < 0) shutdown(sock, SHUT_RDWR);    /* the reader notices */
    pthread_mutex_unlock(&wlock);
}
static void pubs(const char *sub, const char *s, int retain) { pub(sub, s, strlen(s), retain); }
static void pubi(const char *sub, int v, int retain) { char b[16]; snprintf(b, sizeof b, "%d", v); pubs(sub, b, retain); }

/* proto callbacks: core_lock held */
static void start(void) { pubs("event/run", "start", 0); pubi("event/whisper", -1, 0); }
static void audio(const void *pcm, size_t len) { pub("audio/in", pcm, len, 0); }
static void stop(void) { pubs("event/run", "stop", 0); }
static void cancel(void) { pubs("event/run", "cancel", 0); }
static void end(void) { pubs("event/run", "end", 0); }
static void played(void) { pubs("event/run", "played", 0); }
static void volume_changed(int pct) { pubi("state/volume", pct, 1); }
static void mute_changed(int m) { pubi("state/mute", m ? 1 : 0, 1); }
static void button(const char *e) { pubs("event/button", e, 0); }
static void wake(const char *e) { pubs("event/wake", e, 0); }
static void sound(const char *e) { pubs("event/sound", e, 0); }
static void whispered(int w) { pubi("event/whisper", w, 0); }       /* -1 request started, 0 spoken, 1 whispered */
static void print_mdns(void) { }                /* nothing to announce: the Echo is the client */
static void serve(int fd) { (void)fd; }         /* nobody connects to a listening port in this mode */

static long json_int(const char *s, size_t n, const char *key, long dflt)
{
    char buf[128], pat[32]; const char *p;
    if (n >= sizeof buf) n = sizeof buf - 1;
    memcpy(buf, s, n); buf[n] = 0;
    snprintf(pat, sizeof pat, "\"%s\"", key);
    if (!(p = strstr(buf, pat)) || !(p = strchr(p, ':'))) return dflt;
    return strtol(p + 1, NULL, 10);
}

static volatile int tts_drop;   /* a TTS stream that began while listening: dropped whole, begin to end */

static int num(const unsigned char *pl, size_t n, int dflt)
{
    char b[16];
    if (!n || n >= sizeof b) return dflt;
    memcpy(b, pl, n); b[n] = 0;
    return atoi(b);
}

static void handle(const char *sub, const unsigned char *pl, size_t n)
{
    if (!strcmp(sub, "tts/data")) { if (!tts_drop) core_tts_data(pl, n); return; }
    if (!strcmp(sub, "time")) {
        char b[128], *e, *tz; unsigned long ep;
        if (!n || n >= sizeof b) return;
        memcpy(b, pl, n); b[n] = 0;
        ep = strtoul(b, &e, 10);
        if (e == b || ep > 0xffffffffUL) return;
        clock_from_ha((uint32_t)ep);
        tz = e + strspn(e, " \t");
        if (*tz) clock_zone_from_ha(tz);
        return;
    }
    pthread_mutex_lock(&core_lock);
    if (!strcmp(sub, "thinking")) { core_mic_off(); if (core_state() == LISTENING) core_set_state(THINKING); }
    else if (!strcmp(sub, "tts/begin")) {
        if (core_state() == LISTENING) { tts_drop = 1; fprintf(stderr, "mqtt: tts dropped, the mic is open\n"); }
        else {
            tts_drop = 0;
            core_tts_begin((unsigned)json_int((const char *)pl, n, "rate", TTS_RATE), (unsigned)json_int((const char *)pl, n, "channels", 1), 0);
        }
    }
    else if (!strcmp(sub, "tts/end")) { if (tts_drop) tts_drop = 0; else core_tts_end(); }
    else if (!strcmp(sub, "error")) core_error();
    else if (!strcmp(sub, "no_speech")) core_no_speech();
    else if (!strcmp(sub, "volume")) { int v = num(pl, n, -1); if (v >= 0 && v <= 100) core_set_volume(v); }
    else if (!strcmp(sub, "mute")) core_soft_mute(num(pl, n, 0) != 0);
    else if (!strcmp(sub, "identify")) core_identify();
    pthread_mutex_unlock(&core_lock);
}

static double mono(void) { struct timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts); return ts.tv_sec + ts.tv_nsec / 1e9; }

/* One connection, until it fails.  1 if it got as far as being up (the retry delay starts over) */
static int session(unsigned char *buf)
{
    char will[192], prefix[192], topic[256], info[512]; size_t plen; struct mq_pkt pk; int fd, up = 0;
    snprintf(will, sizeof will, "%s/online", base);
    if ((fd = net_connect(host, port, 5)) < 0) return 0;
    { struct timeval tv = { 10, 0 }; int on = 1;
      setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv); setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
      setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on); }
    if (mq_connect(fd, core_node_name(), KEEPALIVE, user[0] ? user : NULL, pass[0] ? pass : NULL, will, "0")) goto out;
    { int r = 0; for (int i = 0; i < 3 && r == 0; i++) r = mq_read(fd, buf, &pk);
      if (r != 1 || pk.type != MQ_CONNACK || pk.len < 2 || pk.body[1]) { fprintf(stderr, "mqtt: broker refused (code %d)\n", r == 1 && pk.len >= 2 ? pk.body[1] : -1); goto out; } }
    snprintf(prefix, sizeof prefix, "%s/cmd/", base);
    snprintf(topic, sizeof topic, "%s#", prefix);
    pthread_mutex_lock(&wlock); sock = fd; pthread_mutex_unlock(&wlock);
    if (mq_subscribe(fd, 1, topic)) goto out;
    snprintf(info, sizeof info, "{\"name\":\"%s\",\"node\":\"%s\",\"model\":\"%s\",\"version\":\"" VERSION "\"}", core_name, core_node_name(), board.model);
    pubs("online", "1", 1); pubs("info", info, 1);
    pthread_mutex_lock(&core_lock);
    core_link(1, 1);
    pubi("state/volume", core_volume(), 1); pubi("state/mute", core_muted() ? 1 : 0, 1);
    pubi("state/whisper_model", core_whisper_model(), 1);
    pthread_mutex_unlock(&core_lock);
    fprintf(stderr, "mqtt: connected to %s:%s as %s\n", host, port, base);
    up = 1;

    double last_rx = mono();
    for (;;) {
        int r = mq_read(fd, buf, &pk);
        if (r < 0) break;
        if (r == 0) {                               /* quiet for 10 s: ask the broker, give up after 35 s of nothing */
            pthread_mutex_lock(&wlock); r = mq_ping(fd); pthread_mutex_unlock(&wlock);
            if (r || mono() - last_rx > 35) break;
            continue;
        }
        last_rx = mono();
        if (pk.type == MQ_PUBLISH) {
            const unsigned char *pl;
            if (!mq_parse_publish(&pk, topic, sizeof topic, &pl, &plen) && !strncmp(topic, prefix, strlen(prefix)))
                handle(topic + strlen(prefix), pl, plen);
        }
    }
out:
    pthread_mutex_lock(&wlock); sock = -1; pthread_mutex_unlock(&wlock);
    close(fd);
    if (up) {
        pthread_mutex_lock(&core_lock); core_link(0, 0); pthread_mutex_unlock(&core_lock);
        fprintf(stderr, "mqtt: disconnected\n");
    }
    return up;
}

static void *run(void *arg)
{
    unsigned char *buf = malloc(MQ_MAX_PACKET); int delay = 2;
    (void)arg;
    if (!buf) return NULL;
    for (;;) {
        if (session(buf)) delay = 2;
        sleep(delay);
        if (delay < 30) delay *= 2;
    }
}

static void init(void)
{
    char b[256], *at, *colon; pthread_t t;
    if (!core_mqtt_broker) { fprintf(stderr, "mqtt: no broker (-M [user[:pass]@]host[:port])\n"); return; }
    snprintf(b, sizeof b, "%s", core_mqtt_broker);
    at = strrchr(b, '@');
    if (at) {
        *at = 0;
        if ((colon = strchr(b, ':'))) { *colon = 0; snprintf(pass, sizeof pass, "%s", colon + 1); }
        snprintf(user, sizeof user, "%s", b);
        memmove(b, at + 1, strlen(at + 1) + 1);
    }
    if ((colon = strrchr(b, ':'))) { *colon = 0; snprintf(port, sizeof port, "%s", colon + 1); }
    snprintf(host, sizeof host, "%s", b);
    snprintf(base, sizeof base, "%s/%s", core_mqtt_prefix, core_node_name());
    if (!pthread_create(&t, NULL, run, NULL)) pthread_detach(t);
}

const struct proto proto_mqtt = {
    .id = "mqtt", .port = 28990, .threaded = 0, .serve = serve, .start = start, .audio = audio, .stop = stop,
    .cancel = cancel, .played = played, .volume_changed = volume_changed, .mute_changed = mute_changed,
    .print_mdns = print_mdns, .sound = sound, .whispered = whispered, .button = button, .wake = wake, .end = end, .init = init,
};

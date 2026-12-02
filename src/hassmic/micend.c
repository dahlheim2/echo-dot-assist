/* The end of a request heard on the Echo: see micend.h.
 *
 * The talker's own speech dips far under its level between words (stops, quiet consonants, breaths: 10-20 dB in
 * 10 ms frames), but its vowels come back within a few dB of it many times a second; a pause of HA's own 0.7 s
 * ("Finished speaking detection" default; relaxed 1.25 s, aggressive 0.25 s) between them is the end.  A frame is
 * compared with the keyword's rms, and voiced frames peak ~5 dB over their own rms (the unit test's syllables too):
 * other voices are left out from 17, 14 or 11 dB under the talker, and a command 6 dB quieter than its wake word
 * still reaches the keyword's rms within 1 dB.  Not measured on the user's kitchen yet: hence the modes, and the log
 * line with the talker's level for each request. */
#include "micend.h"
#include <math.h>
#include <stdio.h>
#include <string.h>

#define FRAME 160
#define BLIND_RISE 8.0f                 /* dB over the noise floor that counts as the talker when the VAD is blind */
#define SPEECH_MIN 30                   /* frames: the talker heard for 300 ms before anything ends */

const char *const micend_names[MICEND_MODES] = { "off", "relaxed", "normal", "aggressive" };
static const float margin[MICEND_MODES] = { 0, 12, 9, 6 };
static const int hold[MICEND_MODES] = { 0, 1250, 700, 450 };

float micend_margin(int mode) { return mode > 0 && mode < MICEND_MODES ? margin[mode] : 0; }
int micend_hold_ms(int mode) { return mode > 0 && mode < MICEND_MODES ? hold[mode] : 0; }

void micend_start(struct micend *e, int mode, float talker_db, uint64_t at, int (*speech)(uint64_t from, uint64_t to))
{
    e->mode = mode > 0 && mode < MICEND_MODES ? mode : MICEND_OFF;
    e->talker_db = talker_db; e->heard = e->quiet = e->ended = 0;
    e->whispering = 0;
    e->acc = 0; e->acc_n = 0;
    memset(e->hist, 0, sizeof e->hist); e->npos = e->frames = 0; e->blind = e->blk_n = 0; e->blk_p = 0; e->floor_db = 0;
    e->at = e->from = at; e->speech = speech; e->vad_frames = e->vad_vetoed = 0;
}

void micend_set_whisper(struct micend *e, int whispering)
{
    e->whispering = whispering;
}

#define WHISPER_MARGIN_EXTRA 15.0f

int micend_run(struct micend *e, const int16_t *pcm, size_t n, int own)
{
    if (!e->mode) return 0;
    for (size_t i = 0; i < n && !e->ended; i++, e->at++) {
        e->acc += (double)pcm[i] * pcm[i];
        if (++e->acc_n < FRAME) continue;
        double db = 10 * log10(e->acc / FRAME / (32768.0 * 32768.0) + 1e-10);
        e->acc = 0; e->acc_n = 0;
        if (own || e->at + 1 <= e->from) continue;
        float margin_db = margin[e->mode] + (e->whispering ? WHISPER_MARGIN_EXTRA : 0.0f);
        e->blk_p += pow(10.0, db / 10);
        if (++e->blk_n == 20) {
            float b = 10 * log10(e->blk_p / 20 + 1e-10);
            if (b < e->floor_db) e->floor_db = b;
            e->blk_p = 0; e->blk_n = 0;
        }
        e->frames++;
        if (e->blind && e->frames == 400) fprintf(stderr, "micend: 4 s in, floor %.1f dBFS, talker frames %d\n", e->floor_db, e->heard);
        if (e->heard < SPEECH_MIN && !e->blind) {
            int s = e->speech ? e->speech(e->at + 1 - FRAME, e->at + 1) : -1;
            if (s > 0) { int k = db > -1 ? 1 : db < -99 ? 99 : (int)-db; e->hist[k]++; e->npos++; }
            if (e->frames == 100) {
                if (e->npos < 20) {
                    e->blind = 1;
                    fprintf(stderr, "micend: %d VAD-positive of 100 frames: VAD blind, energy-only, floor %.1f dBFS\n", e->npos, e->floor_db);
                } else {
                    int k = 99, cum = 0;
                    for (; k > 1; k--) if ((cum += e->hist[k]) * 2 >= e->npos) break;
                    int ok = -(float)k < e->talker_db - margin_db;
                    fprintf(stderr, "micend: %d VAD-positive of 100 frames, median %d dBFS, talker %.1f dBFS%s\n",
                            e->npos, -k, e->talker_db, ok ? ", re-anchored" : "");
                    if (ok) e->talker_db = -(float)k;
                }
            }
        }
        int loud = db >= e->talker_db - margin_db, v = loud && e->speech ? e->speech(e->at + 1 - FRAME, e->at + 1) : -1;
        if (v >= 0) { e->vad_frames++; if (!v) e->vad_vetoed++; }
        if ((e->whispering && loud) || (e->blind ? db >= e->floor_db + BLIND_RISE : (loud && v))) { e->heard++; e->quiet = 0; }
        else if (e->heard >= SPEECH_MIN && ++e->quiet * 10 >= hold[e->mode]) {
            e->ended = 1;
            if (e->blind) fprintf(stderr, "micend: energy-only end, floor %.1f dBFS, talker frames %d\n", e->floor_db, e->heard);
        }
    }
    return e->ended;
}

// device_id.c — 多设备支持：自动生成本机设备号（不使用主机序列号）
//
// 设计要点：
//   - 电池批号来自 set:cal GetBatteryLot（失败回退 set:sys GetBatteryLot）
//   - 为避免同一批电池批号在多台机器上相同，哈希时混入一份 SD 卡持久盐
//   - 盐只生成一次并写入 sdmc:/switch/pctltcp-sysmodule/device.salt
//     => 同一台机器重启/换网络 ID 不变；不同机器即使批号相同也不会撞号
//   - tunnel.conf 可显式指定 device_id / device_name（人工命名优先）
//   - 全程不调用 GetSerialNumber / setcalGetSerialNumber

#include "device_id.h"

#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

extern void log_msg(const char *msg);

#define TUNNEL_CONFIG_PATH  "sdmc:/switch/pctltcp-sysmodule/tunnel.conf"

static char s_device_id[DEVICE_ID_MAX_LEN]   = "";
static char s_device_name[DEVICE_NAME_MAX_LEN] = "";
static char s_device_lot[DEVICE_LOT_MAX_LEN]  = "";
static bool s_ready = false;

/* ------------------------------------------------------------------ */
/*  极小 JSON 读取器（与 heartbeat_client.c 的实现相互独立）             */
/* ------------------------------------------------------------------ */
static const char *json_find_value(const char *json, const char *key) {
    if (!json || !key) return NULL;
    char pattern[96];
    snprintf(pattern, sizeof(pattern), "\"%s\"", key);
    const char *pos = strstr(json, pattern);
    if (!pos) return NULL;
    pos += strlen(pattern);
    while (*pos == ' ' || *pos == '\t' || *pos == '\n' || *pos == '\r' || *pos == ':') pos++;
    return pos;
}

static bool json_read_string(const char *value, char *buf, size_t bufsize) {
    if (!value || *value != '"' || !buf || bufsize == 0) return false;
    value++;
    size_t i = 0;
    while (*value && *value != '"' && i < bufsize - 1) {
        if (*value == '\\' && *(value + 1)) value++;
        buf[i++] = *value++;
    }
    buf[i] = '\0';
    return (*value == '"');
}

/* ------------------------------------------------------------------ */
/*  清洗：只保留 [A-Za-z0-9._-]，其余字符折叠为 '-'，避免破坏 JSON / URL  */
/* ------------------------------------------------------------------ */
static void sanitize(const char *src, char *dst, size_t dstsz) {
    if (!src || !dst || dstsz == 0) return;
    size_t i = 0;
    for (; *src && i < dstsz - 1; src++) {
        unsigned char c = (unsigned char)*src;
        bool keep = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                    (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.';
        dst[i++] = keep ? (char)c : '-';
    }
    dst[i] = '\0';
    while (i > 0 && dst[i - 1] == '-') dst[--i] = '\0';
}

/* FNV-1a 64 */
static u64 fnv1a(const void *data, size_t len) {
    const u8 *p = (const u8 *)data;
    u64 h = 14695981039346656037ULL;
    for (size_t i = 0; i < len; i++) {
        h ^= (u64)p[i];
        h *= 1099511628211ULL;
    }
    return h;
}

/* ------------------------------------------------------------------ */
/*  SD 卡持久盐：首次运行生成，之后固定                                   */
/* ------------------------------------------------------------------ */
static void load_or_create_salt(u8 salt[16], const u8 *extra, size_t extra_len) {
    memset(salt, 0, 16);

    FILE *f = fopen(DEVICE_ID_SALT_PATH, "r");
    if (f) {
        char line[80] = "";
        if (fgets(line, sizeof(line), f)) {
            unsigned long long a = 0, b = 0;
            if (sscanf(line, "%16llx%16llx", &a, &b) == 2) {
                for (int i = 0; i < 8; i++) {
                    salt[i]     = (u8)(a >> (56 - 8 * i));
                    salt[8 + i] = (u8)(b >> (56 - 8 * i));
                }
                fclose(f);
                return;
            }
        }
        fclose(f);
    }

    /* 生成：系统 tick + 当前时间 + 可取得的硬件数据（非序列号） */
    u64 tick = svcGetSystemTick();
    u64 now  = (u64)time(NULL);
    u8 seed[128];
    size_t n = 0;
    memcpy(seed + n, &tick, sizeof(tick)); n += sizeof(tick);
    memcpy(seed + n, &now,  sizeof(now));  n += sizeof(now);
    if (extra && extra_len) {
        size_t take = extra_len < (sizeof(seed) - n) ? extra_len : (sizeof(seed) - n);
        memcpy(seed + n, extra, take); n += take;
    }
    u64 a = fnv1a(seed, n);
    u64 b = fnv1a(seed + (n > 1 ? 1 : 0), n > 1 ? n - 1 : 1) ^ 0x9E3779B97F4A7C15ULL;

    for (int i = 0; i < 8; i++) {
        salt[i]     = (u8)(a >> (56 - 8 * i));
        salt[8 + i] = (u8)(b >> (56 - 8 * i));
    }

    FILE *out = fopen(DEVICE_ID_SALT_PATH, "w");
    if (out) {
        fprintf(out, "%016llX%016llX\n",
                (unsigned long long)a, (unsigned long long)b);
        fclose(out);
        log_msg("device_id: created persistent salt on SD card");
    } else {
        log_msg("device_id: WARNING cannot persist salt (ID may change after reboot)");
    }
}

/* ------------------------------------------------------------------ */
/*  读取电池批号 + Wi-Fi MAC（仅作盐的附加熵，不作为设备号输出）             */
/* ------------------------------------------------------------------ */
static bool read_battery_lot(SetBatteryLot *out, u8 *hwbuf, size_t *hwlen) {
    memset(out, 0, sizeof(*out));
    *hwlen = 0;
    bool ok = false;

    if (R_SUCCEEDED(setcalInitialize())) {
        SetCalMacAddress mac;
        memset(&mac, 0, sizeof(mac));
        if (R_SUCCEEDED(setcalGetWirelessLanMacAddress(&mac)) && *hwlen == 0) {
            memcpy(hwbuf, mac.addr, 6);
            *hwlen = 6;
        }
        if (R_SUCCEEDED(setcalGetBatteryLot(out))) ok = true;
        setcalExit();
    }

    if (!ok) {
        memset(out, 0, sizeof(*out));
        if (R_SUCCEEDED(setsysInitialize())) {
            if (R_SUCCEEDED(setsysGetBatteryLot(out))) ok = true;
            setsysExit();
        }
    }
    return ok;
}

/* 批号是否可用：至少 4 个可打印字符且不是全同一个字符/全 0 */
static bool lot_is_usable(const SetBatteryLot *lot) {
    int printable = 0;
    bool all_same = true;
    char first = 0;
    for (int i = 0; i < 0x18; i++) {
        char c = lot->lot[i];
        if (c >= 0x20 && c <= 0x7E) {
            printable++;
            if (printable == 1) first = c;
            else if (c != first) all_same = false;
        }
    }
    return (printable >= 4) && !all_same;
}

/* ------------------------------------------------------------------ */
/*  初始化                                                             */
/* ------------------------------------------------------------------ */
void device_id_init(void) {
    if (s_ready) return;

    /* 1) 读取配置里的人工指定值（可选） */
    char cfg_id[DEVICE_ID_MAX_LEN] = "";
    char cfg_name[DEVICE_NAME_MAX_LEN] = "";
    FILE *f = fopen(TUNNEL_CONFIG_PATH, "r");
    if (f) {
        char buf[2048];
        size_t n = fread(buf, 1, sizeof(buf) - 1, f);
        fclose(f);
        buf[n] = '\0';
        const char *v = json_find_value(buf, "device_id");
        if (v) json_read_string(v, cfg_id, sizeof(cfg_id));
        v = json_find_value(buf, "device_name");
        if (v) json_read_string(v, cfg_name, sizeof(cfg_name));
    }

    /* 2) 电池批号 + 附加硬件熵 */
    SetBatteryLot lot;
    u8 hwbuf[32];
    size_t hwlen = 0;
    bool lot_ok = read_battery_lot(&lot, hwbuf, &hwlen);
    if (lot_ok && !lot_is_usable(&lot)) lot_ok = false;

    /* 3) 持久盐（把批号与 MAC 一起混进去，保证同批号机器 ID 不同） */
    u8 mix[64];
    size_t mixlen = 0;
    if (lot_ok) { memcpy(mix + mixlen, lot.lot, 0x18); mixlen += 0x18; }
    if (hwlen && mixlen + hwlen <= sizeof(mix)) {
        memcpy(mix + mixlen, hwbuf, hwlen); mixlen += hwlen;
    }
    u8 salt[16];
    load_or_create_salt(salt, mixlen ? mix : NULL, mixlen);

    /* 4) 生成 device_id / 可读批号 */
    if (lot_ok) {
        char tmp[0x19];
        memcpy(tmp, lot.lot, 0x18);
        tmp[0x18] = '\0';
        sanitize(tmp, s_device_lot, sizeof(s_device_lot));

        u8 hashbuf[64];
        size_t hlen = 0;
        memcpy(hashbuf + hlen, lot.lot, 0x18); hlen += 0x18;
        memcpy(hashbuf + hlen, salt, 16);     hlen += 16;
        u64 h = fnv1a(hashbuf, hlen);
        snprintf(s_device_id, sizeof(s_device_id), "BAT-%012llX",
                 (unsigned long long)(h & 0xFFFFFFFFFFFFULL));
    } else {
        u64 h = fnv1a(salt, sizeof(salt));
        snprintf(s_device_id, sizeof(s_device_id), "SD-%012llX",
                 (unsigned long long)(h & 0xFFFFFFFFFFFFULL));
    }

    if (cfg_id[0]) {
        sanitize(cfg_id, s_device_id, sizeof(s_device_id));
    }
    if (cfg_name[0]) {
        sanitize(cfg_name, s_device_name, sizeof(s_device_name));
    } else {
        snprintf(s_device_name, sizeof(s_device_name), "%s", s_device_id);
    }

    s_ready = true;

    char msg[192];
    snprintf(msg, sizeof(msg), "device_id: id=%s name=%s lot=%s source=%s",
             s_device_id, s_device_name,
             s_device_lot[0] ? s_device_lot : "none",
             cfg_id[0] ? "config" : (lot_ok ? "battery-lot" : "sd-random"));
    log_msg(msg);
}

const char *device_id_get(void)   { return s_ready ? s_device_id   : "unknown"; }
const char *device_name_get(void) { return s_ready ? s_device_name : "unknown"; }
const char *device_lot_get(void)  { return s_ready ? s_device_lot  : ""; }

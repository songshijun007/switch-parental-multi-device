#ifndef DEVICE_ID_H
#define DEVICE_ID_H

#include <switch.h>

/*
 * 多设备支持：每台 Switch 启动时自动生成一个稳定、非主机序列号的 device_id。
 *
 * 生成优先级：
 *   1) tunnel.conf 里的 "device_id"（可选，便于手动给三台机器取名/避免撞号）
 *   2) 电池批号 BatteryLot（set:cal / set:sys）+ 本机 SD 卡持久盐 的哈希 -> "BAT-xxxxxxxxxxxx"
 *   3) 电池批号不可用时 -> SD 卡持久随机 ID "SD-xxxxxxxxxxxx"
 *
 * 明确不读取 GetSerialNumber / setcalGetSerialNumber（主机序列号）。
 * 同一台机器重启、换 IP、换网络，device_id 保持不变。
 */

#define DEVICE_ID_MAX_LEN    64
#define DEVICE_NAME_MAX_LEN  64
#define DEVICE_LOT_MAX_LEN   32
#define DEVICE_ID_SALT_PATH  "sdmc:/switch/pctltcp-sysmodule/device.salt"

/* 在 init_services() 里、启动心跳线程之前调用一次 */
void device_id_init(void);

/* 以下返回值均为内部静态缓冲区，只读；多线程安全（初始化后不再修改） */
const char *device_id_get(void);       /* 心跳上报的设备号 */
const char *device_name_get(void);     /* 显示名（可选，默认等于 device_id） */
const char *device_lot_get(void);       /* 清洗后的原始电池批号字符串，便于核对；无则为空串 */

#endif

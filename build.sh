#!/usr/bin/env bash
# 本机已有 devkitPro + libnx 时，一键编译 NRO + sysmodule NSP。
# 没有工具链时请直接用 .github/workflows/build-all.yml（GitHub Actions 自动构建）。
set -euo pipefail

: "${DEVKITPRO:?请先设置 DEVKITPRO，例如 export DEVKITPRO=/opt/devkitpro}"
export DEVKITA64="${DEVKITA64:-$DEVKITPRO/devkitA64}"
export PATH="$DEVKITA64/bin:$DEVKITPRO/tools/bin:$PATH"

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

echo "==> 编译 NRO 插件（switch-parental-timer）"
make -C switch-parental-timer clean 2>/dev/null || true
make -C switch-parental-timer

echo "==> 编译 sysmodule（switch-pctltcp-remoteandlocal v2.1）"
make -C switch-pctltcp-remoteandlocal clean 2>/dev/null || true
make -C switch-pctltcp-remoteandlocal

echo "==> 汇总产物到 out/"
TID=010000000000BD23
mkdir -p "out/atmosphere/contents/$TID/flags" "out/switch/pctltcp-sysmodule"
cp switch-parental-timer/parental_control_manager.nro out/switch/
cp switch-pctltcp-remoteandlocal/pctltcp-sysmodule.nsp "out/atmosphere/contents/$TID/exefs.nsp"
cp switch-pctltcp-remoteandlocal/toolbox.json "out/atmosphere/contents/$TID/"
touch "out/atmosphere/contents/$TID/flags/boot2.flag"
cp switch-pctltcp-remoteandlocal/tunnel.conf.example out/switch/pctltcp-sysmodule/tunnel.conf.example
find out -type f | sort
echo "完成。"

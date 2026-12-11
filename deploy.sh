#!/usr/bin/env bash
# deploy.sh trae2api-web 发布/部署脚本（单台宿主机 compose 部署）。
#
# 解决的问题（2026-12-11）：此前每次升级都手工 `cp docker-compose.yml docker-compose.yml.bak-<版本>-<日期>`，
# 结果在宿主机上堆出多份内容几乎相同的备份（只差 image 版本号一行），
# 既无回滚价值（配置变更极少），又污染目录、干扰排查。
#
# 本脚本的备份策略：
#   - **默认不备份**。compose 文件的实质配置（mem_limit / 环境变量 / 卷 / 端口）极少变动，
#     版本升级只改 image 标签一行，回滚只需把 image 改回旧版本号即可，无需文件副本。
#   - 只有**配置实质变更**时才备份（用 --backup 显式指定），且文件名固定为
#     docker-compose.yml.bak（不带版本号/日期），覆盖写，不会堆积。
#
# 用法：
#   ./deploy.sh <版本号>              # 拉取镜像 → 改 image 标签 → 重启
#   ./deploy.sh <版本号> --backup     # 同上，但先备份一次（固定文件名，覆盖写）
#   ./deploy.sh <版本号> --no-pull    # 不 pull（离线/镜像已存在）
#   ./deploy.sh --rollback            # 回滚到上一个镜像版本（读 .last_version）
set -euo pipefail

COMPOSE_DIR="${COMPOSE_DIR:-/opt/1panel/docker/compose/trae2api}"
COMPOSE_FILE="$COMPOSE_DIR/docker-compose.yml"
IMAGE_REPO="${IMAGE_REPO:-ghcr.io/aibyhub/trae2api-web}"
SERVICE="${SERVICE:-tw2api}"
STATE_FILE="$COMPOSE_DIR/.last_version"

usage() { sed -n '2,25p' "$0" | sed 's/^# \{0,1\}//'; exit 1; }

[ $# -ge 1 ] || usage

cd "$COMPOSE_DIR"
[ -f "$COMPOSE_FILE" ] || { echo "compose 文件不存在: $COMPOSE_FILE" >&2; exit 1; }

current_version() {
  grep -oE "${IMAGE_REPO}:[0-9]+\.[0-9]+\.[0-9]+" "$COMPOSE_FILE" | head -1 | sed "s#.*:##"
}

# --- 回滚模式 ---------------------------------------------------------------
if [ "$1" = "--rollback" ]; then
  [ -f "$STATE_FILE" ] || { echo "无回滚记录: $STATE_FILE" >&2; exit 1; }
  prev=$(cat "$STATE_FILE")
  cur=$(current_version)
  [ -n "$prev" ] || { echo "回滚记录为空" >&2; exit 1; }
  [ "$prev" != "$cur" ] || { echo "回滚目标与当前版本相同（$cur），无需回滚" >&2; exit 1; }
  echo "回滚：$cur → $prev"
  sed -i "s#${IMAGE_REPO}:[0-9]\+\.[0-9]\+\.[0-9]\+#${IMAGE_REPO}:${prev}#" "$COMPOSE_FILE"
  docker compose up -d --wait
  # 回滚后把记录改成被回滚掉的版本（再执行 --rollback 可回到回滚前），
  # 而不是清空（清空会导致回滚不可逆）。
  echo "$cur" > "$STATE_FILE"
  echo "已回滚到 $prev（再执行 --rollback 可回到 $cur）"
  exit 0
fi

VERSION="$1"; shift
DO_BACKUP=0; DO_PULL=1
for arg in "$@"; do
  case "$arg" in
    --backup)  DO_BACKUP=1 ;;
    --no-pull) DO_PULL=0 ;;
    *) echo "未知参数: $arg" >&2; usage ;;
  esac
done

cur=$(current_version)
echo "当前版本: ${cur:-<无>}  →  目标版本: $VERSION"

# --- 备份：仅在配置实质变更时手动指定，且固定文件名（覆盖写，不堆积）-------
if [ "$DO_BACKUP" = "1" ]; then
  cp "$COMPOSE_FILE" "$COMPOSE_FILE.bak"
  echo "已备份 → $COMPOSE_FILE.bak（覆盖写）"
fi

# --- 记录上一版本，供 --rollback 使用 ---------------------------------------
# 注意：目标版本 == 当前版本（幂等重跑）时**不更新**回滚记录，
# 否则一次无意义的重跑会把「上一版本」覆盖成自己，回滚能力失效。
if [ -n "$cur" ] && [ "$cur" != "$VERSION" ]; then
  echo "$cur" > "$STATE_FILE"
fi

# --- 改 image 标签 ----------------------------------------------------------
sed -i "s#${IMAGE_REPO}:[0-9]\+\.[0-9]\+\.[0-9]\+#${IMAGE_REPO}:${VERSION}#" "$COMPOSE_FILE"

grep -q "${IMAGE_REPO}:${VERSION}" "$COMPOSE_FILE" || {
  echo "改写 image 标签失败（未匹配到 ${IMAGE_REPO}:<版本>）" >&2
  echo "当前文件内容：" >&2; grep -n 'image:' "$COMPOSE_FILE" >&2
  exit 1
}

docker compose config >/dev/null || { echo "compose 语法校验失败，已中止" >&2; exit 1; }
echo "compose 校验通过"

# --- 拉取 + 重启 ------------------------------------------------------------
if [ "$DO_PULL" = "1" ]; then
  echo "拉取镜像 ${IMAGE_REPO}:${VERSION} ..."
  docker pull "${IMAGE_REPO}:${VERSION}"
fi

docker compose up -d --wait
echo "部署完成: ${IMAGE_REPO}:${VERSION}"
docker compose ps

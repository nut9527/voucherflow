#!/usr/bin/env bash
# 只在一次性还原容器中运行。读取封存的日志副本，不需要连接原主库。
set -euo pipefail
umask 077
stage=arguments
donor_pid=
work=
finish() {
    local code=$?
    trap - EXIT
    if (( code )); then echo "VF_BINLOG_ERROR=$stage" >&2; fi
    if [[ -n $donor_pid ]]; then
        kill "$donor_pid" 2>/dev/null || true
        wait "$donor_pid" || true
    fi
    if [[ $work == /tmp/vf-log-source.?????????? && -d $work && ! -L $work ]]; then
        rm -rf -- "$work"
    fi
    exit "$code"
}
trap finish EXIT
[[ $# == 6 && $EUID == 0 && ${VF_BINLOG_RESTORE:-} == isolated ]]
archive=$1 first=$2 start=$3 last=$4 stop=$5 database=$6
[[ $archive == /* && -d $archive && ! -L $archive ]]
[[ $database =~ ^[a-zA-Z0-9_]+$ && $database == "$MYSQL_DATABASE" ]]
[[ $first =~ ^([a-zA-Z0-9_-]+)\.([0-9]{6})$ ]]
prefix=${BASH_REMATCH[1]}
lo=$((10#${BASH_REMATCH[2]}))
[[ $last =~ ^([a-zA-Z0-9_-]+)\.([0-9]{6})$ && ${BASH_REMATCH[1]} == "$prefix" ]]
hi=$((10#${BASH_REMATCH[2]}))
[[ $start =~ ^[1-9][0-9]{0,9}$ && $stop =~ ^[1-9][0-9]{0,9}$ ]]
(( lo > 0 && lo <= hi && start >= 4 && stop >= 4 && (lo != hi || start <= stop) ))

stage=manifest
cd "$archive"
[[ -f checksums.sha256 && ! -L checksums.sha256 ]]
declare -A hashes
while read -r hash name extra || [[ -n $hash ]]; do
    [[ $hash =~ ^[a-f0-9]{64}$ && $name =~ ^[a-zA-Z0-9_-]+\.[0-9]{6}$ && -z $extra ]]
    [[ ! -v hashes[$name] ]]
    hashes[$name]=$hash
done <checksums.sha256
(( ${#hashes[@]} == hi - lo + 1 ))
for ((i=lo; i<=hi; i++)); do
    printf -v file '%s.%06d' "$prefix" "$i"
    [[ -v hashes[$file] && -f $file && ! -L $file ]]
    [[ $(sha256sum "$file") == "${hashes[$file]}  $file" ]]
done
stage=range
(( start <= $(stat -c %s "$first") && stop <= $(stat -c %s "$last") ))
marker=/var/lib/mysql/.vf-binlog-restore
[[ ! -e $marker ]]
target() {
    MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --no-defaults -uroot --protocol=socket -N -B --raw "$@"
}
stage=target
[[ -z $(target -e 'SHOW REPLICA STATUS') ]]
[[ $(target -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='$database'") -gt 0 ]]
[[ $(target -e 'SELECT @@global.gtid_mode') == OFF ]]

# 先验证全部分段，随后在副本上启动临时源。原始归档、源库和业务进程均不参与恢复。
stage=source-init
work=$(mktemp -d /tmp/vf-log-source.XXXXXXXXXX)
chown mysql:mysql "$work"
data=$work/db
base=(mysqld --no-defaults --user=mysql --datadir="$data" --log-error="$work/source.err"
      --secure-file-priv=NULL --innodb-buffer-pool-size=64M --performance-schema=OFF)
"${base[@]}" --initialize-insecure --skip-log-bin
stage=source-files
for ((i=lo; i<=hi; i++)); do
    printf -v file '%s.%06d' "$prefix" "$i"
    cp "$file" "$data/$file"
    printf './%s\n' "$file" >>"$data/$prefix.index"
done
chown mysql:mysql "$data/$prefix".*
stage=source-start
"${base[@]}" --bind-address=127.0.0.1 --port=13306 --mysqlx=OFF --socket="$work/source.sock" \
    --pid-file="$work/source.pid" --server-id=2147483646 --skip-name-resolve \
    --log-bin="$prefix" --log-bin-index="$prefix.index" --binlog-expire-logs-seconds=0 &
donor_pid=$!
source_sql() {
    mysql --no-defaults -uroot --socket="$work/source.sock" -N -B --raw "$@"
}
for ((i=0; i<150; i++)); do
    if source_sql -e 'SELECT 1' >/dev/null 2>&1; then break; fi
    kill -0 "$donor_pid"
    sleep .2
done
stage=boundary
# FROM 必须是有效事件边界，拒绝从事件中间或损坏的文件开始。
source_sql -e "SHOW BINLOG EVENTS IN '$first' FROM $start LIMIT 1;
               SHOW BINLOG EVENTS IN '$last' FROM $stop LIMIT 1" >/dev/null
if [[ $first == "$last" && $start == "$stop" ]]; then
    touch "$marker"
    echo VF_BINLOG_REPLAY=OK
    exit 0
fi

stage=channel
secret=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
# 登录凭据经标准输入送入，临时源仅监听本容器回环地址。
source_sql <<SQL
SET SESSION sql_log_bin=0;
CREATE USER 'vf_reader'@'127.0.0.1' IDENTIFIED BY '$secret';
GRANT REPLICATION SLAVE ON *.* TO 'vf_reader'@'127.0.0.1';
ALTER USER 'root'@'localhost' ACCOUNT LOCK;
SQL
# 写入开始后禁止在半恢复的同一目标重试。
( set -C; : >"$marker" )
target <<SQL
CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=13306, SOURCE_USER='vf_reader',
    SOURCE_PASSWORD='$secret', GET_SOURCE_PUBLIC_KEY=1, SOURCE_CONNECT_RETRY=1,
    SOURCE_LOG_FILE='$first', SOURCE_LOG_POS=$start FOR CHANNEL 'vf_restore';
CHANGE REPLICATION FILTER REPLICATE_DO_DB = ($database) FOR CHANNEL 'vf_restore';
START REPLICA UNTIL SOURCE_LOG_FILE='$last', SOURCE_LOG_POS=$stop FOR CHANNEL 'vf_restore';
SQL
stage=replay
for ((i=0; i<600; i++)); do
    status=$(target --column-names -e "SHOW REPLICA STATUS FOR CHANNEL 'vf_restore'\G")
    field() { awk -v key="$1:" '$1==key {print $2}' <<<"$status"; }
    io=$(field Last_IO_Errno)
    sql=$(field Last_SQL_Errno)
    if [[ $io != 0 || $sql != 0 ]]; then
        stage="replay-io-${io:-unknown}-sql-${sql:-unknown}"
        exit 1
    fi
    if [[ $(field Replica_SQL_Running) == No && $(field Relay_Source_Log_File) == "$last" \
          && $(field Exec_Source_Log_Pos) == "$stop" ]]; then
        stage=detach
        target -e "STOP REPLICA FOR CHANNEL 'vf_restore'; RESET REPLICA ALL FOR CHANNEL 'vf_restore';"
        echo VF_BINLOG_REPLAY=OK
        exit 0
    fi
    sleep .2
done
exit 1

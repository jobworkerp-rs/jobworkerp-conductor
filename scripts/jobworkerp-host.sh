#!/usr/bin/env bash
# jobworkerp-host.sh: install and start jobworkerp (all-in-one, standalone) on
# this host in one run, and let it register itself with a jobworkerp
# conductor. Run with --help for the options.
#
# The release archive is checked against the SHA256SUMS of the same release
# before anything is extracted. Running it again with the same options is
# safe: an installed version is not fetched again and the settings are
# rewritten to the same content, apart from jobworkerp.local.env (see --help).
#
# Exit status: 1 when fetching, checking or starting fails, 2 on usage errors
# and on hosts jobworkerp has no build for.
#
# Kept compatible with the bash 3.2 shipped with macOS.
set -euo pipefail

RELEASES_URL=${JOBWORKERP_HOST_RELEASE_URL:-https://github.com/jobworkerp-rs/jobworkerp-rs/releases}
ATTESTATION_REPO=jobworkerp-rs/jobworkerp-rs
# The Linux builds link against the glibc of Ubuntu 24.04.
MIN_GLIBC=2.39
# The first jobworkerp with PluginService, which plugin install needs.
MIN_PLUGIN_INSTALL_VERSION=0.27
MEMBERS=(all-in-one LICENSE-MIT LICENSE-APACHE THIRD-PARTY-LICENSES.txt)
UNIT_NAME=jobworkerp.service

usage() {
  cat <<'EOF'
Usage: jobworkerp-host.sh [options]

Installs jobworkerp (all-in-one, standalone) under a prefix and starts it in
the foreground, or as a systemd service with --systemd.

Registration with a conductor (all optional; without --conductor-url the node
does not register):
  --conductor-url URL        conductor gRPC address, e.g. http://10.0.0.1:9090
  --join-token-file PATH     file holding the conductor's join token
  --join-token TOKEN         the join token itself (stored in the env file;
                             other local users can see it in ps, so prefer
                             --join-token-file)
  --name NAME                node name (default: the hostname)
  --node-url URL             address the conductor reaches this node at
                             (default: http://<LAN IPv4>:<gRPC port>)
  --description TEXT         shown to agents choosing a host
  --label KEY=VALUE          label shown to agents (repeatable)

jobworkerp:
  --grpc-addr HOST:PORT      gRPC listen address (jobworkerp default 0.0.0.0:9000)
  --default-concurrency N    jobs run at once on the default channel
  --channels A,B             extra channels ...
  --channel-concurrencies N,M  ... and their concurrency; give all three or none
  --env KEY=VALUE            any other jobworkerp setting (repeatable, wins last)
  --env-file PATH            KEY=VALUE lines read before --env (repeatable)
  --disable-plugin-install   refuse plugins the conductor installs; they are
                             accepted by default on jobworkerp 0.27.0 or
                             later and kept in <prefix>/work/installed-plugins
  --enable-plugin-install    accept them, and refuse an older --version

Installation:
  --version latest|X.Y.Z     jobworkerp release (default: latest)
  --prefix DIR               where to install (default: /opt/jobworkerp as
                             root, ~/.local/share/jobworkerp otherwise)
  --verify-attestation       also verify the build provenance with gh
  --systemd                  install a systemd unit and (re)start it
  --user                     ... as a user unit instead of a system unit
  --run-as USER              ... run the system unit as USER
  --no-start                 install and configure only
  -h, --help                 show this help

<prefix>/jobworkerp.env is rewritten from the options on every run. Put the
settings of this host in <prefix>/jobworkerp.local.env instead (created empty
on the first run): it is never rewritten, and its KEY=VALUE lines override
the options, the env files and --env. jobworkerp reads it at every start.

jobworkerp runs any command a job asks for with the rights of its user; run
it as a dedicated user (--run-as) unless agents should be able to maintain
the host. A plugin is code jobworkerp loads with the same rights; unless
--disable-plugin-install is given, anyone who reaches the gRPC port can
install one, as they can run any command. Keep the port on a trusted network.
EOF
}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

usage_error() {
  printf 'ERROR: %s\n' "$*" >&2
  printf "Run '%s --help' for the options.\n" "${0##*/}" >&2
  exit 2
}

log() {
  printf '%s\n' "$*" >&2
}

# --- environment entries ----------------------------------------------------
# bash 3.2 has no associative arrays: the env file is kept as parallel arrays
# in insertion order, and a later value for a key replaces the earlier one in
# place.
env_keys=()
env_values=()

# env_index <key>: prints the index of <key>, or fails.
env_index() {
  local i
  for ((i = 0; i < ${#env_keys[@]}; i++)); do
    if [[ "${env_keys[i]}" == "$1" ]]; then
      printf '%s' "${i}"
      return 0
    fi
  done
  return 1
}

# set_env <key> <value>: every value is checked as it comes in, as one that is
# overridden later may still be written: the env file gets the generated
# values even where the host settings override them.
set_env() {
  local i
  check_value "$1" "$2"
  if i=$(env_index "$1"); then
    env_values[i]=$2
  else
    env_keys+=("$1")
    env_values+=("$2")
  fi
}

get_env() {
  local i
  i=$(env_index "$1") || return 1
  printf '%s' "${env_values[i]}"
}

# add_assignment <where> <KEY=VALUE>: an assignment from an env file or --env.
add_assignment() {
  local where=$1 assignment=$2 key
  [[ "${assignment}" == *=* ]] || usage_error "${where}: expected KEY=VALUE, got '${assignment}'"
  key=${assignment%%=*}
  [[ "${key}" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || usage_error "${where}: invalid name '${key}'"
  set_env "${key}" "${assignment#*=}"
}

# read_env_file <file>: its KEY=VALUE lines, skipping blanks and comments.
read_env_file() {
  local file=$1 line
  [[ -r "${file}" && -f "${file}" ]] || usage_error "cannot read the env file ${file}"
  # shellcheck disable=SC2094 # the file name only labels error messages
  while IFS= read -r line || [[ -n "${line}" ]]; do
    [[ -n "${line//[[:space:]]/}" && "${line}" != \#* ]] || continue
    add_assignment "${file}" "${line}"
  done <"${file}"
}

# check_value <name> <value>: the env file is read by systemd as well as by
# this script, so values must mean the same to both: one line, no quotes or
# backslashes systemd would interpret, no surrounding blanks it would strip.
check_value() {
  case "$2" in
    *$'\n'* | *$'\r'*) usage_error "$1: the value must be one line" ;;
    *\\* | \"* | \'*) usage_error "$1: the value must not contain a backslash or start with a quote" ;;
    [[:space:]]* | *[[:space:]]) usage_error "$1: the value must not start or end with a blank" ;;
  esac
}

# --- options ----------------------------------------------------------------
conductor_url=
join_token=
join_token_file=
node_name=
node_url=
description=
labels=()
grpc_addr=
default_concurrency=
channels=
channel_concurrencies=
extra_env=()
env_files=()
version=latest
prefix=
systemd=0
systemd_user=0
run_as=
no_start=0
verify_attestation=0
enable_plugin_install=0
disable_plugin_install=0
# Decided by decide_plugin_install once the version is known.
plugin_install=0

parse_args() {
  local option value
  while [[ $# -gt 0 ]]; do
    option=$1
    if [[ "${option}" == --*=* ]]; then
      set -- "${option%%=*}" "${option#*=}" "${@:2}"
      option=$1
    fi
    case "${option}" in
      -h | --help)
        usage
        exit 0
        ;;
      --systemd) systemd=1 ;;
      --user) systemd_user=1 ;;
      --no-start) no_start=1 ;;
      --verify-attestation) verify_attestation=1 ;;
      --enable-plugin-install) enable_plugin_install=1 ;;
      --disable-plugin-install) disable_plugin_install=1 ;;
      --*)
        value=${2-}
        case "${option}" in
          --conductor-url) conductor_url=${value} ;;
          --join-token) join_token=${value} ;;
          --join-token-file) join_token_file=${value} ;;
          --name) node_name=${value} ;;
          --node-url) node_url=${value} ;;
          --description) description=${value} ;;
          --label) labels+=("${value}") ;;
          --grpc-addr) grpc_addr=${value} ;;
          --default-concurrency) default_concurrency=${value} ;;
          --channels) channels=${value} ;;
          --channel-concurrencies) channel_concurrencies=${value} ;;
          --env) extra_env+=("${value}") ;;
          --env-file) env_files+=("${value}") ;;
          --version) version=${value} ;;
          --prefix) prefix=${value} ;;
          --run-as) run_as=${value} ;;
          *) usage_error "unknown option: ${option}" ;;
        esac
        [[ $# -ge 2 ]] || usage_error "${option} needs a value"
        shift
        ;;
      *) usage_error "unknown option: ${option}" ;;
    esac
    shift
  done
}

# is_version <text>: a release version (X.Y.Z, optionally with a suffix). It
# becomes a directory name, so nothing else may pass.
is_version() {
  [[ "$1" =~ ^[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.-]+)?$ ]]
}

# absolute <path>: <path> from /, without requiring it to exist yet.
absolute() {
  if [[ "$1" == /* ]]; then
    printf '%s' "$1"
  else
    printf '%s/%s' "$(pwd -P)" "$1"
  fi
}

validate_args() {
  local token label
  if [[ -n "${conductor_url}" ]]; then
    # jobworkerp only logs these mistakes and runs unregistered, so they are
    # caught here before anything is installed.
    if [[ -n "${join_token}" && -n "${join_token_file}" ]]; then
      usage_error "give --join-token or --join-token-file, not both"
    fi
    if [[ -n "${join_token_file}" ]]; then
      [[ -r "${join_token_file}" && -f "${join_token_file}" ]] \
        || usage_error "cannot read the join token file ${join_token_file}"
      token=$(tr -d '[:space:]' <"${join_token_file}")
      [[ -n "${token}" ]] || usage_error "the join token file ${join_token_file} is empty"
    elif [[ -z "${join_token}" ]]; then
      usage_error "--conductor-url needs --join-token-file or --join-token"
    fi
  elif [[ -n "${join_token}${join_token_file}${node_name}${node_url}${description}" ]]; then
    usage_error "--join-token(-file), --name, --node-url and --description need --conductor-url"
  fi
  # Checked one by one: once joined, a blank inside the list is not caught.
  for label in ${labels[@]+"${labels[@]}"}; do
    [[ "${label}" =~ ^[^=,]+=[^,]*$ ]] || usage_error "--label: expected KEY=VALUE without commas, got '${label}'"
    check_value "--label" "${label}"
  done
  [[ "${enable_plugin_install}" -eq 0 || "${disable_plugin_install}" -eq 0 ]] \
    || usage_error "give --enable-plugin-install or --disable-plugin-install, not both"
  [[ "${version}" == latest ]] || is_version "${version#v}" \
    || usage_error "--version: expected latest or X.Y.Z, got '${version}'"
  version=${version#v}
  if [[ -n "${grpc_addr}" && ! "${grpc_addr}" =~ ^.+:[0-9]{1,5}$ ]]; then
    usage_error "--grpc-addr: expected HOST:PORT, got '${grpc_addr}'"
  fi
}

# decide_plugin_install: on unless --disable-plugin-install. An older
# jobworkerp would start without PluginService and ignore the settings, so
# they are left out for it, and --enable-plugin-install is refused.
decide_plugin_install() {
  [[ "${disable_plugin_install}" -eq 0 ]] || return 0
  if version_at_least "${version}" "${MIN_PLUGIN_INSTALL_VERSION}"; then
    plugin_install=1
  elif [[ "${enable_plugin_install}" -eq 1 ]]; then
    usage_error "--enable-plugin-install needs jobworkerp ${MIN_PLUGIN_INSTALL_VERSION} or later, not ${version}"
  else
    log "jobworkerp ${version} cannot install plugins (${MIN_PLUGIN_INSTALL_VERSION} or later can); plugin install stays off"
  fi
}

# home_dir <XDG directory> <fallback under HOME> <what needs it>: the XDG
# directory if set, else the fallback; cron and env -i may leave HOME unset.
home_dir() {
  if [[ -n "$1" ]]; then
    printf '%s' "$1"
  elif [[ -n "${HOME:-}" ]]; then
    printf '%s/%s' "${HOME}" "$2"
  else
    usage_error "HOME is not set, so there is no place for $3"
  fi
}

env_file=
host_env_file=
applied_state_file=

# resolve_paths: the prefix (with its default), the files under it, and the
# token file as absolute paths, since jobworkerp runs from its work directory.
resolve_paths() {
  if [[ -z "${prefix}" ]]; then
    if [[ "$(id -u)" -eq 0 ]]; then
      prefix=/opt/jobworkerp
    else
      prefix="$(home_dir "${XDG_DATA_HOME:-}" .local/share "the installation; give --prefix")/jobworkerp"
    fi
  fi
  prefix=$(absolute "${prefix}")
  env_file="${prefix}/jobworkerp.env"
  host_env_file="${prefix}/jobworkerp.local.env"
  applied_state_file="${prefix}/.systemd-applied-state"
  [[ -z "${join_token_file}" ]] || join_token_file=$(absolute "${join_token_file}")
}

# The values written to the env file, for the first entries of env_keys: the
# host settings are left out, as jobworkerp reads them from their own file.
generated_values=()

# build_env <work dir>: the entries jobworkerp starts with, from the defaults,
# the options, the env files, --env and the host settings, in that order. The
# host settings are checked here as well, though jobworkerp reads them itself.
build_env() {
  local work_dir=$1 file line labels_joined
  set_env STORAGE_TYPE Standalone
  set_env SQLITE_URL "sqlite://${work_dir}/jobworkerp.sqlite3"
  set_env PLUGINS_RUNNER_DIR "${work_dir}/plugins"
  if [[ "${plugin_install}" -eq 1 ]]; then
    set_env PLUGIN_INSTALL_ENABLED true
    # Outside PLUGINS_RUNNER_DIR, as jobworkerp requires: installed plugins
    # are registered from its records, not by scanning a directory.
    set_env PLUGIN_INSTALL_DIR "${work_dir}/installed-plugins"
  fi
  # jobworkerp ignores every LOG_ setting unless both of these are set. JSON
  # keeps each event on one line without colour codes, for journald and log
  # files.
  set_env LOG_USE_JSON true
  set_env LOG_USE_STDOUT true
  set_env LOG_FILE_DIR "${work_dir}/log"
  # jobworkerp filters by RUST_LOG as well as LOG_LEVEL, and logs errors only
  # without it.
  set_env RUST_LOG info
  [[ -z "${grpc_addr}" ]] || set_env GRPC_ADDR "${grpc_addr}"
  if [[ -n "${conductor_url}" ]]; then
    set_env CONDUCTOR_URL "${conductor_url}"
    if [[ -n "${join_token_file}" ]]; then
      set_env CONDUCTOR_JOIN_TOKEN_FILE "${join_token_file}"
    else
      set_env CONDUCTOR_JOIN_TOKEN "${join_token}"
    fi
    [[ -z "${node_name}" ]] || set_env CONDUCTOR_NODE_NAME "${node_name}"
    [[ -z "${node_url}" ]] || set_env CONDUCTOR_NODE_URL "${node_url}"
    [[ -z "${description}" ]] || set_env CONDUCTOR_NODE_DESCRIPTION "${description}"
  fi
  if [[ ${#labels[@]} -gt 0 ]]; then
    labels_joined=$(IFS=,; printf '%s' "${labels[*]}")
    set_env WORKER_INSTANCE_LABELS "${labels_joined}"
  fi
  [[ -z "${default_concurrency}" ]] || set_env WORKER_DEFAULT_CONCURRENCY "${default_concurrency}"
  [[ -z "${channels}" ]] || set_env WORKER_CHANNELS "${channels}"
  [[ -z "${channel_concurrencies}" ]] || set_env WORKER_CHANNEL_CONCURRENCIES "${channel_concurrencies}"
  for file in ${env_files[@]+"${env_files[@]}"}; do
    read_env_file "${file}"
  done
  for line in ${extra_env[@]+"${extra_env[@]}"}; do
    add_assignment "--env" "${line}"
  done
  generated_values=("${env_values[@]}")
  apply_host_env
  check_worker_settings
  check_plugin_install_dir
}

# apply_host_env: the host settings over the generated entries. set_env
# replaces in place, so the generated entries keep their indexes.
apply_host_env() {
  local i
  [[ -e "${host_env_file}" ]] || return 0
  read_env_file "${host_env_file}"
  # Only the name is shown: the value may be the join token.
  for ((i = 0; i < ${#generated_values[@]}; i++)); do
    [[ "${env_values[i]}" == "${generated_values[i]}" ]] \
      || log "${host_env_file} overrides ${env_keys[i]}"
  done
}

# check_plugin_install_dir: --env may move the directory. jobworkerp runs from
# its work directory and refuses a relative path, and an empty one would only
# fail once the release is installed, so both are refused here.
check_plugin_install_dir() {
  local dir
  [[ "${plugin_install}" -eq 1 ]] || return 0
  dir=$(get_env PLUGIN_INSTALL_DIR)
  [[ "${dir}" == /* ]] || usage_error "PLUGIN_INSTALL_DIR must be an absolute path, got '${dir}'"
}

# jobworkerp falls back to its defaults for all three WORKER_ settings when
# one is missing or malformed, and pairs channels with concurrencies silently
# dropping the extras; both are refused here instead.
check_worker_settings() {
  local concurrency names numbers given=0 number
  local -a name_list number_list
  concurrency=$(get_env WORKER_DEFAULT_CONCURRENCY) && given=$((given + 1))
  names=$(get_env WORKER_CHANNELS) && given=$((given + 1))
  numbers=$(get_env WORKER_CHANNEL_CONCURRENCIES) && given=$((given + 1))
  [[ "${given}" -ne 0 ]] || return 0
  [[ "${given}" -eq 3 ]] \
    || usage_error "give all of --default-concurrency, --channels and --channel-concurrencies (WORKER_DEFAULT_CONCURRENCY, WORKER_CHANNELS, WORKER_CHANNEL_CONCURRENCIES), or none"
  IFS=, read -r -a name_list <<<"${names}"
  IFS=, read -r -a number_list <<<"${numbers}"
  for number in "${concurrency}" ${number_list[@]+"${number_list[@]}"}; do
    [[ "${number}" =~ ^[1-9][0-9]*$ ]] || usage_error "'${number}' is not a positive number of jobs"
  done
  [[ "${names}" =~ ^[^,]+(,[^,]+)*$ ]] || usage_error "--channels: expected A,B,..."
  [[ ${#name_list[@]} -eq ${#number_list[@]} ]] \
    || usage_error "--channels and --channel-concurrencies must have the same number of items"
}

# --- platform ---------------------------------------------------------------
target=

# version_at_least <version> <minimum>, for MAJOR.MINOR versions.
version_at_least() {
  local major=${1%%.*} minor=${1#*.} min_major=${2%%.*} min_minor=${2#*.}
  minor=${minor%%.*}
  [[ "${major}" =~ ^[0-9]+$ && "${minor}" =~ ^[0-9]+$ ]] || return 1
  ((major > min_major || (major == min_major && minor >= min_minor)))
}

detect_target() {
  local platform os arch glibc
  platform=${JOBWORKERP_HOST_UNAME:-"$(uname -s) $(uname -m)"}
  os=${platform%% *}
  arch=${platform#* }
  case "${os}:${arch}" in
    Linux:x86_64 | Linux:amd64) target=x86_64-unknown-linux-gnu ;;
    Linux:aarch64 | Linux:arm64) target=aarch64-unknown-linux-gnu ;;
    Darwin:arm64 | Darwin:aarch64) target=aarch64-apple-darwin ;;
    *) usage_error "jobworkerp has no build for ${os} ${arch} (Linux x86_64/aarch64, macOS arm64)" ;;
  esac
  if [[ "${os}" == Linux ]]; then
    glibc=${JOBWORKERP_HOST_GLIBC_VERSION:-$(getconf GNU_LIBC_VERSION 2>/dev/null | awk '{ print $2 }' || true)}
    version_at_least "${glibc:-none}" "${MIN_GLIBC}" \
      || usage_error "jobworkerp needs glibc ${MIN_GLIBC} or later (Ubuntu 24.04, Debian 13); this host has ${glibc:-no glibc}. Run jobworkerp in a container instead (see the jobworkerp-rs README)."
  fi
}

units=

# writable_dir <dir>: <dir>, or the nearest directory above it that exists,
# can be written to.
writable_dir() {
  local dir=$1
  while [[ ! -d "${dir}" ]]; do
    dir=$(dirname "${dir}")
  done
  [[ -w "${dir}" ]]
}

validate_systemd() {
  if [[ "${systemd}" -eq 0 ]]; then
    [[ "${systemd_user}" -eq 0 && -z "${run_as}" ]] || usage_error "--user and --run-as need --systemd"
    return 0
  fi
  [[ "${target}" == *linux* ]] || usage_error "--systemd is only available on Linux"
  [[ "${systemd_user}" -eq 0 || -z "${run_as}" ]] || usage_error "--run-as applies to system units, not --user"
  # The unit names paths under the prefix, where systemd reads % as a
  # specifier, $ as a variable, and splits or unescapes at blanks, quotes and
  # backslashes; refused rather than escaped for each directive.
  [[ "${prefix}" != *[%\$\"\'\\[:space:]]* ]] \
    || usage_error "--systemd: the --prefix ${prefix} must not contain %, \$, quotes, backslashes or blanks"
  if [[ -n "${run_as}" ]]; then
    id -u "${run_as}" >/dev/null 2>&1 || usage_error "--run-as: no such user: ${run_as}"
    check_token_readable_by "${run_as}"
  fi
  if [[ -n "${JOBWORKERP_HOST_SYSTEMD_DIR:-}" ]]; then
    units=${JOBWORKERP_HOST_SYSTEMD_DIR}
  elif [[ "${systemd_user}" -eq 1 ]]; then
    units="$(home_dir "${XDG_CONFIG_HOME:-}" .config "a user unit")/systemd/user"
  else
    units=/etc/systemd/system
  fi
  writable_dir "${units}" \
    || usage_error "cannot write units to ${units}; run as root, or use --user for a user unit"
}

# check_token_readable_by <user>: jobworkerp reads the token file as the
# service user, and only logs it when it cannot.
check_token_readable_by() {
  local user=$1
  [[ -n "${join_token_file}" && "${user}" != "$(id -un)" ]] || return 0
  if [[ "$(id -u)" -eq 0 ]] && command -v runuser >/dev/null; then
    runuser -u "${user}" -- test -r "${join_token_file}" \
      || usage_error "${user} cannot read the join token file ${join_token_file}; jobworkerp would run unregistered"
  else
    log "WARNING: cannot check that ${user} can read ${join_token_file}"
  fi
}

# --- versions ---------------------------------------------------------------
# release_tag_of <url>: the tag in a .../releases/tag/<tag> URL, or nothing.
release_tag_of() {
  case "$1" in
    */releases/tag/?*) printf '%s' "${1##*/releases/tag/}" ;;
  esac
}

installed_version() {
  local link
  link=$(readlink "${prefix}/current" 2>/dev/null) || return 1
  printf '%s' "${link#versions/}"
}

# resolve_version: turns latest into a version, from where releases/latest
# redirects to (the API would limit unauthenticated requests).
resolve_version() {
  local redirect tag installed
  [[ "${version}" == latest ]] || return 0
  redirect=$(curl -fsS -o /dev/null -w '%{redirect_url}' "${RELEASES_URL}/latest" 2>/dev/null || true)
  tag=$(release_tag_of "${redirect}")
  if [[ -n "${tag}" ]] && is_version "${tag#v}"; then
    version=${tag#v}
    return 0
  fi
  if installed=$(installed_version) && [[ -x "${prefix}/versions/${installed}/all-in-one" ]]; then
    log "WARNING: cannot tell the latest jobworkerp release; keeping the installed ${installed}"
    version=${installed}
    return 0
  fi
  die "cannot tell the latest jobworkerp release from ${RELEASES_URL}/latest; give --version"
}

sha256_of() {
  if command -v sha256sum >/dev/null; then
    sha256sum "$1" | awk '{ print $1 }'
  else
    shasum -a 256 "$1" | awk '{ print $1 }'
  fi
}

staging=
cleanup_staging() {
  [[ -z "${staging}" ]] || rm -rf "${staging}"
}

# fetch_release <dest>: downloads the release archive, checks it, and puts its
# all-in-one and licenses at <dest> only once all of that succeeded.
fetch_release() {
  local dest=$1 archive="jobworkerp-${target}.tar.gz" base="${RELEASES_URL}/download/v${version}"
  local expected actual member path mode
  mkdir -p "${prefix}/versions"
  staging=$(mktemp -d "${prefix}/versions/.staging.XXXXXX")
  trap cleanup_staging EXIT
  mkdir -p "${staging}/extract" "${staging}/out"
  log "Fetching ${base}/${archive}"
  curl -fsSL -o "${staging}/${archive}" "${base}/${archive}" || die "download failed: ${base}/${archive}"
  curl -fsSL -o "${staging}/SHA256SUMS" "${base}/SHA256SUMS" || die "download failed: ${base}/SHA256SUMS"
  expected=$(awk -v f="${archive}" '$2 == f || $2 == "*" f { print $1 }' "${staging}/SHA256SUMS")
  [[ -n "${expected}" ]] || die "SHA256SUMS of ${version} has no entry for ${archive}"
  actual=$(sha256_of "${staging}/${archive}")
  [[ "${actual}" == "${expected}" ]] \
    || die "checksum mismatch for ${archive}: expected ${expected}, got ${actual}"
  if [[ "${verify_attestation}" -eq 1 ]]; then
    command -v gh >/dev/null || die "--verify-attestation needs the GitHub CLI (gh)"
    gh attestation verify "${staging}/${archive}" --repo "${ATTESTATION_REPO}" >&2 \
      || die "the build provenance of ${archive} could not be verified"
  fi
  # Only the files that are installed; tar fails when one is missing.
  tar -xzf "${staging}/${archive}" -C "${staging}/extract" --no-same-owner \
    "${MEMBERS[@]/#/jobworkerp-${target}/}" || die "${archive} lacks one of: ${MEMBERS[*]}"
  for member in "${MEMBERS[@]}"; do
    path="${staging}/extract/jobworkerp-${target}/${member}"
    [[ -f "${path}" && ! -L "${path}" ]] || die "${archive}: ${member} is not a regular file"
    mode=0644
    [[ "${member}" != all-in-one ]] || mode=0755
    install -m "${mode}" "${path}" "${staging}/out/${member}"
  done
  rm -rf "${dest}"
  mv "${staging}/out" "${dest}"
  # Removed here as well: a foreground start replaces this process, and the
  # EXIT trap would never run.
  cleanup_staging
  staging=
  log "Installed jobworkerp ${version} in ${dest}"
}

# install_version: makes current point at the version, fetching it unless it
# is installed already.
install_version() {
  local dest="${prefix}/versions/${version}"
  if [[ -x "${dest}/all-in-one" ]]; then
    log "jobworkerp ${version} is already installed in ${dest}"
  else
    fetch_release "${dest}"
  fi
  switch_current
}

# switch_current: points current at the version by renaming a new link over
# it, so a service (re)starting meanwhile never finds current missing.
switch_current() {
  local link="${prefix}/.current.$$"
  ln -sfn "versions/${version}" "${link}"
  if [[ "${target}" == *apple* ]]; then
    mv -fh "${link}" "${prefix}/current"
  else
    mv -fT "${link}" "${prefix}/current"
  fi
}

# --- configuration and start ------------------------------------------------
# write_atomically <file>: stdin as <file> (mode 600, as it may hold the join
# token), replaced in one rename so that a service starting meanwhile never
# reads half of it.
write_atomically() {
  local tmp
  tmp=$(mktemp "$1.XXXXXX")
  cat >"${tmp}"
  mv "${tmp}" "$1"
}

write_env_file() {
  local tmp i
  tmp=$(mktemp "${env_file}.XXXXXX")
  chmod 600 "${tmp}"
  {
    printf '# Written by jobworkerp-host.sh, which rewrites it on every run: put the\n'
    printf '# settings of this host in jobworkerp.local.env, which it keeps.\n'
    for ((i = 0; i < ${#generated_values[@]}; i++)); do
      printf '%s=%s\n' "${env_keys[i]}" "${generated_values[i]}"
    done
    # jobworkerp reads the token file only when it starts. With the file's
    # checksum here, a new token in the same file changes the env file, so a
    # systemd run restarts the service; systemd skips the comment.
    [[ -z "${join_token_file}" ]] \
      || printf '# join token file sha256: %s\n' "$(sha256_of "${join_token_file}")"
  } >"${tmp}"
  # Earlier versions of this script left the env file as the place for edits
  # by hand, so the previous content is kept whenever it changes.
  if [[ -f "${env_file}" ]] && ! cmp -s "${env_file}" "${tmp}"; then
    write_atomically "${env_file}.bak" <"${env_file}"
    log "Saved the previous ${env_file} as ${env_file}.bak"
  fi
  mv "${tmp}" "${env_file}"
  log "Wrote ${env_file}"
}

# write_host_env_template: an empty host settings file to edit, unless there
# is one.
write_host_env_template() {
  [[ ! -e "${host_env_file}" ]] || return 0
  write_atomically "${host_env_file}" <<'EOF'
# Settings of this host for jobworkerp, one KEY=VALUE per line. They override
# jobworkerp.env, and jobworkerp-host.sh never rewrites this file. Values are
# one line, without quotes or backslashes, as systemd reads them as well.
EOF
  log "Wrote ${host_env_file} for the settings of this host"
}

prepare_work_dir() {
  local work_dir=$1 install_dir=
  mkdir -p "${work_dir}/plugins" "${work_dir}/log"
  # jobworkerp does not start when the directory is missing; --env may have
  # put it elsewhere.
  if [[ "${plugin_install}" -eq 1 ]]; then
    install_dir=$(get_env PLUGIN_INSTALL_DIR)
    mkdir -p -- "${install_dir}"
  fi
  # jobworkerp also reads a .env from its working directory and the ones
  # above it; an empty one here keeps settings from elsewhere out.
  [[ -e "${work_dir}/.env" ]] || : >"${work_dir}/.env"
  if [[ -n "${run_as}" ]]; then
    chown -R "${run_as}" "${work_dir}"
    # The service user writes the plugins there. Only the directory itself: an
    # existing one given with --env may hold files that are not ours to hand over.
    [[ -z "${install_dir}" ]] || chown -- "${run_as}" "${install_dir}"
    # The service user must reach all-in-one even when root's umask is 077.
    chmod go+rx "${prefix}" "${prefix}/versions" "${prefix}/versions/${version}"
  fi
}

start_foreground() {
  local work_dir=$1 vars=("PATH=${PATH:-/usr/bin:/bin}") i
  [[ -z "${HOME:-}" ]] || vars+=("HOME=${HOME}")
  for ((i = 0; i < ${#env_keys[@]}; i++)); do
    vars+=("${env_keys[i]}=${env_values[i]}")
  done
  cd "${work_dir}"
  log "Starting jobworkerp ${version} (stop with Ctrl-C)"
  exec env -i "${vars[@]}" "${prefix}/current/all-in-one"
}

unit_content() {
  local work_dir=$1
  cat <<EOF
[Unit]
Description=jobworkerp (all-in-one)
Wants=network-online.target
After=network-online.target

[Service]
Type=simple
EnvironmentFile=${env_file}
EnvironmentFile=-${host_env_file}
WorkingDirectory=${work_dir}
ExecStart="${prefix}/current/all-in-one"
Restart=on-failure
RestartSec=5
EOF
  [[ -z "${run_as}" ]] || printf 'User=%s\n' "${run_as}"
  printf '\n[Install]\n'
  if [[ "${systemd_user}" -eq 1 ]]; then
    printf 'WantedBy=default.target\n'
  else
    printf 'WantedBy=multi-user.target\n'
  fi
}

# What a running service would have to be restarted for.
state_fingerprint() {
  {
    readlink "${prefix}/current" 2>/dev/null || true
    cat "${env_file}" 2>/dev/null || true
    cat "${host_env_file}" 2>/dev/null || true
    cat "${units}/${UNIT_NAME}" 2>/dev/null || true
  } | cksum
}

# install_unit <work dir>: a running service is restarted only when the
# version, the settings or the unit differ from those it was last (re)started
# with here, so running it again does not interrupt the jobs in progress. The
# host settings are edited before a run, so comparing the state before and
# after the run would miss them. A restart by hand in between is not seen, and
# costs one more restart.
install_unit() {
  local work_dir=$1 unit state systemctl=(systemctl)
  unit="${units}/${UNIT_NAME}"
  mkdir -p "$(dirname "${unit}")" || die "cannot create $(dirname "${unit}")"
  if ! unit_content "${work_dir}" >"${unit}.tmp" || ! mv "${unit}.tmp" "${unit}"; then
    die "cannot write ${unit}"
  fi
  log "Wrote ${unit}"
  [[ "${no_start}" -eq 0 ]] || return 0
  [[ "${systemd_user}" -eq 0 ]] || systemctl+=(--user)
  "${systemctl[@]}" daemon-reload
  "${systemctl[@]}" enable "${UNIT_NAME}"
  state=$(state_fingerprint)
  if [[ "${state}" != "$(cat "${applied_state_file}" 2>/dev/null || true)" ]]; then
    "${systemctl[@]}" restart "${UNIT_NAME}"
  else
    "${systemctl[@]}" start "${UNIT_NAME}"
  fi
  printf '%s\n' "${state}" | write_atomically "${applied_state_file}"
  log "jobworkerp is running as ${UNIT_NAME}; see: ${systemctl[*]} status ${UNIT_NAME}"
}

main() {
  local work_dir
  parse_args "$@"
  validate_args
  resolve_paths
  work_dir="${prefix}/work"
  detect_target
  validate_systemd
  # Before anything is created, so that a refused version or setting leaves
  # nothing; the version comes first, as it decides the plugin install.
  resolve_version
  decide_plugin_install
  build_env "${work_dir}"

  mkdir -p "${prefix}"
  install_version
  prepare_work_dir "${work_dir}"
  write_env_file
  write_host_env_template

  if [[ "${systemd}" -eq 1 ]]; then
    install_unit "${work_dir}"
  elif [[ "${no_start}" -eq 0 ]]; then
    start_foreground "${work_dir}"
  fi
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi

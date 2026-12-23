#!/usr/bin/env bash
set -euo pipefail

os=$1
tool=$2

go_at_least() {
    [[ $(printf '%s\n' "$1" "$have" | sort -V | head -1) == "$1" ]]
}

can_download_go() {
    [[ $os == linux && $tool == go && -n ${want:-} && -n ${DGDAO_GO:-} ]] && go_at_least 1.21
}

check() {
    error="$tool is not installed."
    case "$tool" in
        go)
            want=
            command -v go >/dev/null || return 1
            error="Cannot read the installed Go version."
            have=$(GOTOOLCHAIN=local go version | awk '{sub(/^go/, "", $3); print $3}') || return 1
            [[ $have =~ ^[0-9]+\.[0-9]+(\.[0-9]+)?$ ]] || return 1
            want=${GO_VERSION:-$(awk '$1 == "go" {print $2; exit}' go.mod)}
            error="go $have is older than the $want required by go.mod."
            go_at_least "$want" || return 1
            echo "ok: go $have"
            ;;
        cc)
            if [[ $os == darwin ]]; then
                echo "ok: Go race tests do not require cgo on macOS"
                return 0
            fi
            cc=$(go env CC)
            error="C compiler $cc is missing. Go race tests require cgo."
            command -v "${cc%% *}" >/dev/null || return 1
            if [[ $(go env CGO_ENABLED) != 1 ]]; then
                printf 'Error: Go race tests require cgo.\n\n  export CGO_ENABLED=1\n  make deps AUTO_INSTALL=true\n' >&2
                exit 1
            fi
            echo "ok: cgo ($cc)"
            ;;
        docker)
            docker --version >/dev/null 2>&1 || return 1
            echo "ok: docker"
            ;;
        compose)
            error="docker compose is not installed."
            docker compose version >/dev/null 2>&1 || return 1
            echo "ok: docker compose"
            ;;
    esac
}

if check; then exit 0; fi

if [[ $os == darwin ]]; then
    case "$tool" in
        go) install=(brew install go) ;;
        *)  install=(brew install --cask docker) ;;
    esac
    if ! command -v brew >/dev/null; then
        if [[ $AUTO_INSTALL == true ]]; then
            installer=$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)
            NONINTERACTIVE=1 /bin/bash -c "$installer"
        else
            error="$error Install Homebrew from https://brew.sh first."
        fi
    fi
elif command -v apt-get >/dev/null; then
    case "$tool" in
        go) package=golang-go ;;
        cc) package=build-essential ;;
        docker) package=docker.io ;;
        compose)
            package=docker-compose-plugin
            if apt-cache show docker-compose-v2 >/dev/null 2>&1; then package=docker-compose-v2; fi
            ;;
    esac
    install=(sudo apt-get install -y "$package")
else
    if command -v dnf >/dev/null; then pm=dnf
    elif command -v yum >/dev/null; then pm=yum
    else
        printf 'Error: %s No supported package manager found (apt, dnf, yum).\n\n' "$error" >&2
        printf '  Install %s manually and add it to PATH.\n  AUTO_INSTALL=true requires apt, dnf or yum.\n' "${tool/compose/docker compose}" >&2
        exit 1
    fi
    case "$tool" in
        go) package=golang ;;
        cc) package=gcc ;;
        docker) package=docker-ce ;;
        compose) package=docker-compose-plugin ;;
    esac
    install=(sudo "$pm" install -y "$package")
fi

if [[ $AUTO_INSTALL == true ]]; then
    if ! can_download_go; then
        if [[ $os == linux ]]; then echo "Linux package installation requires sudo." >&2; fi
        if [[ ${install[1]} == apt-get ]]; then sudo apt-get update; fi
        if "${install[@]}" && check; then exit 0; fi
    fi
    if can_download_go; then
        if root=$(GOTOOLCHAIN="go$want" go env GOROOT) &&
            [[ $root == /* && -x $root/bin/go && ! -e $DGDAO_GO ]] &&
            PATH="$root/bin:$PATH" check >/dev/null; then
            mkdir -p "${DGDAO_GO%/*}"
            ln -sTf "$root" "$DGDAO_GO"
            hash -r
            if check; then exit 0; fi
        fi
    fi
fi

printf 'Error: %s\n\n  %s\n' "$error" "${install[*]}" >&2
if [[ $tool == go ]]; then
    echo "  If the package is too old, install Go from https://go.dev/dl/ and add its bin directory to PATH." >&2
fi
printf '\n  Or re-run with AUTO_INSTALL=true to install automatically.\n' >&2
exit 1

#!/usr/bin/env bash
set -euo pipefail

os=$1
tool=$2

check() {
    error="$tool is not installed."
    case "$tool" in
        go)
            command -v go >/dev/null || return 1
            error="Cannot read the installed Go version."
            have=$(GOTOOLCHAIN=local go version | awk '{sub(/^go/, "", $3); print $3}') || return 1
            [[ $have =~ ^[0-9]+\.[0-9]+(\.[0-9]+)?$ ]] || return 1
            want=$(awk '$1 == "go" {print $2; exit}' go.mod)
            error="go $have is older than the $want required by go.mod."
            [[ $(printf '%s\n' "$want" "$have" | sort -V | head -1) == "$want" ]] || return 1
            echo "ok: go $have"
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
    if ! command -v brew >/dev/null; then
        if [[ $AUTO_INSTALL == true ]]; then
            installer=$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)
            NONINTERACTIVE=1 /bin/bash -c "$installer"
        else
            printf 'Error: %s Homebrew is not installed.\n\n  https://brew.sh\n\n  Or re-run with AUTO_INSTALL=true to install automatically.\n' "$error" >&2
            exit 1
        fi
    fi
    case "$tool" in
        go) install=(brew install go) ;;
        *)  install=(brew install --cask docker) ;;
    esac
elif command -v apt-get >/dev/null; then
    case "$tool" in
        go) package=golang-go ;;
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
        echo "Error: No supported package manager found (apt, dnf, yum)." >&2
        exit 1
    fi
    case "$tool" in
        go) package=golang ;;
        docker) package=docker-ce ;;
        compose) package=docker-compose-plugin ;;
    esac
    install=(sudo "$pm" install -y "$package")
fi

if [[ $AUTO_INSTALL == true ]]; then
    if [[ $os == linux ]]; then echo "Linux package installation requires sudo." >&2; fi
    if [[ ${install[1]} == apt-get ]]; then sudo apt-get update; fi
    if "${install[@]}" && check; then exit 0; fi
fi

printf 'Error: %s\n\n  %s\n' "$error" "${install[*]}" >&2
if [[ $tool == go ]]; then
    echo "  If the package is too old, install Go from https://go.dev/dl/ and add its bin directory to PATH." >&2
fi
printf '\n  Or re-run with AUTO_INSTALL=true to install automatically.\n' >&2
exit 1

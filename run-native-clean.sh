#!/bin/zsh

set -euo pipefail

BIN="./build/native/nativeCompile/app"

### -i configurando um container do Zero, sem variáveis de ambiente !
exec env -i LANG="pt_BR.UTF-8" LC_ALL="pt_BR.UTF-8" "$BIN"

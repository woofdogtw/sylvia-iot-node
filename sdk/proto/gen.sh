#!/bin/sh
# Generates `mq/msg/sylvia-iot-sdk.js` and `mq/msg/sylvia-iot-sdk.d.ts` from
# `proto/sylvia-iot-sdk.proto`.
#
# The `.proto` file is the same as `sylvia-iot-sdk/proto/sylvia-iot-sdk.proto` of sylvia-iot-core.
# Copy it from sylvia-iot-core when it changes and then run this script.
#
# Requirements: run `npm install` to install `protobufjs-cli` of `devDependencies`.

set -e

cd "$(dirname "$0")/.."

npx pbjs -t static-module -w commonjs --no-verify --no-convert --no-delimited \
    --no-typeurl -o mq/msg/sylvia-iot-sdk.js proto/sylvia-iot-sdk.proto
npx pbts -o mq/msg/sylvia-iot-sdk.d.ts mq/msg/sylvia-iot-sdk.js

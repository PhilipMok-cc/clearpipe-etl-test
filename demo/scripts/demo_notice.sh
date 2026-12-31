#!/bin/sh
# Example of a script that a schedule runs. The parameters arrive as PARAM_<NAME>.
echo "month end run '$1' for $PARAM_BIZ_DATE is ready (environment: $CLEARPIPE_ENV)"

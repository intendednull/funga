# shellcheck shell=bash
# The crates that are published, those first on which others depend. Read by package.sh and publish.sh.
crates=(funga-stroma-wire funga-stroma-macros funga-stroma-core funga-stroma funga-stroma-host funga-trametes funga-xylaria funga-armillaria funga-mycena-pictures funga-mycena)
# shellcheck disable=SC2034 # used by who reads this
packages=(); for c in "${crates[@]}"; do packages+=(-p "$c"); done

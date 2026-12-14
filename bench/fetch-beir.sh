#!/usr/bin/env bash
# Downloads BEIR datasets for quarry-bench and unpacks them.
#
#   bench/fetch-beir.sh [-d DIR] [dataset ...]
#
# Datasets default to scifact, nfcorpus and fiqa; DIR defaults to
# $QUARRY_BENCH_DATA or ./bench/data. Each lands in DIR/<name>/ with
# corpus.jsonl, queries.jsonl and qrels/test.tsv; a dataset already there is
# skipped, so DIR can be kept between runs. The zips come from the official
# BEIR mirror. Their MD5 sums (from the BEIR README) are checked; a mismatch
# is fatal only with BEIR_STRICT=1, since the mirror has re-zipped files
# before.
set -euo pipefail

dir="${QUARRY_BENCH_DATA:-bench/data}"
if [[ "${1:-}" == "-d" ]]; then
	dir="$2"
	shift 2
fi
datasets=("$@")
if [[ ${#datasets[@]} -eq 0 ]]; then
	datasets=(scifact nfcorpus fiqa)
fi

base="https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets"

md5_of() {
	case "$1" in
	scifact) echo 5f7d1de60b170fc8027bb7898e2efca1 ;;
	nfcorpus) echo a89dba18a62ef92f7d323ec890a0d38d ;;
	fiqa) echo 17918ed23cd04fb15047f73e6c3bd9d9 ;;
	*) echo "" ;;
	esac
}

mkdir -p "$dir"
for name in "${datasets[@]}"; do
	if [[ -f "$dir/$name/corpus.jsonl" && -f "$dir/$name/qrels/test.tsv" ]]; then
		echo "$name: already in $dir/$name"
		continue
	fi
	tmp="$(mktemp -d)"
	trap 'rm -rf "$tmp"' EXIT
	echo "$name: downloading $base/$name.zip"
	curl -fsSL --retry 3 -o "$tmp/$name.zip" "$base/$name.zip"
	want="$(md5_of "$name")"
	if [[ -n "$want" ]]; then
		got="$(md5sum "$tmp/$name.zip" | cut -d' ' -f1)"
		if [[ "$got" != "$want" ]]; then
			echo "$name: MD5 $got differs from the published $want" >&2
			if [[ "${BEIR_STRICT:-}" == "1" ]]; then
				exit 1
			fi
		fi
	fi
	unzip -q "$tmp/$name.zip" -d "$tmp/out"
	if [[ ! -f "$tmp/out/$name/corpus.jsonl" ]]; then
		echo "$name: the zip has no $name/corpus.jsonl" >&2
		exit 1
	fi
	rm -rf "${dir:?}/$name"
	mv "$tmp/out/$name" "$dir/$name"
	rm -rf "$tmp"
	trap - EXIT
	echo "$name: ready in $dir/$name"
done

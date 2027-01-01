#!/bin/sh
# Builds and checks the bundled programs that exec mounts into every sandbox at
# /opt/deepflow: a static git, a static ssh, a static shell and the platform CLIs, each
# CLI behind the deepflow-cli-wrapper.
#
# Usage: tools/bundle.sh build <out-dir> <arch>
#        tools/bundle.sh check [--layout-only] <dir> <arch>
#   <arch> is amd64 or arm64. build needs Docker and the network; it refuses an architecture
#   the host cannot run. check --layout-only looks at the file tree only; a full check also
#   inspects every ELF file in the pinned Alpine image and, for the host's architecture, runs
#   the programs from a read-only mount at /opt/deepflow.
# Exit status: 0 success, 1 build or check failure, 2 usage error.
set -eu

ALPINE_IMAGE=alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
FIXED=/opt/deepflow
CLIS="gh"
GIT_MIN_MAJOR=2
GIT_MIN_MINOR=40

GIT_VERSION=2.98.0
GIT_SHA256=e47d8a27b093a7f1c3bb7dd0b11af9a9f187b14b62349033f45e7e3c7ad15725
SSH_VERSION=10.7p2
SSH_SHA256_B64='FvkQB64LlzC6+qLV8uzwheA+gV0sQoPDJbS/uyDRJGA='
# curl.se publishes no SHA-256; the tarball was verified once against this key's signature
# when pinning, and the hash is what the build checks.
CURL_VERSION=8.24.0
CURL_SHA256=fc2186817a3966cc99567da5d7284bcd5ed0538d654a634f666ebeeeebe4b174
GH_VERSION=2.105.0
GH_SHA256_AMD64=79e7ab5db738c48777b696e374f8b428f0647debfb424f44d2f426370407fe2f
GH_SHA256_ARM64=b1278c75107423d818f1937fd92cafc9e5e9b606631568f68d7fb816f5885a02

die() {
	echo "bundle.sh: $*" >&2
	exit 1
}

usage() {
	echo "bundle.sh: $*" >&2
	echo "usage: bundle.sh build <out-dir> <arch>" >&2
	echo "       bundle.sh check [--layout-only] <dir> <arch>" >&2
	echo "       <arch> is amd64 or arm64" >&2
	exit 2
}

valid_arch() {
	case $1 in
	amd64 | arm64) return 0 ;;
	*) return 1 ;;
	esac
}

host_arch() {
	case $(uname -m) in
	x86_64) echo amd64 ;;
	aarch64 | arm64) echo arm64 ;;
	*) uname -m ;;
	esac
}

# can_run_arch succeeds when the host runs containers of the architecture natively or through a
# registered emulator.
can_run_arch() {
	[ "$1" = "$(host_arch)" ] && return 0
	case $1 in
	amd64) [ -e /proc/sys/fs/binfmt_misc/qemu-x86_64 ] ;;
	arm64) [ -e /proc/sys/fs/binfmt_misc/qemu-aarch64 ] ;;
	esac
}

# Inside the builder container: $1 is the architecture.
build_inside() {
	arch=$1
	exec 2>&1
	apk add --no-cache build-base linux-headers openssl openssl-dev openssl-libs-static \
		zlib-dev zlib-static busybox-static ca-certificates curl xz perl >/dev/null
	mkdir -p /work /out/bin /out/libexec /out/etc /out/share
	cd /work
	fetch() { curl -fsSL --retry 3 -o "$2" "$1"; }
	verify() { echo "$1  $2" | sha256sum -c -; }

	# libcurl: static, OpenSSL, no compiled-in CA bundle, path or fallback.
	fetch "https://curl.se/download/curl-$CURL_VERSION.tar.xz" curl.tar.xz
	verify "$CURL_SHA256" curl.tar.xz
	tar xf curl.tar.xz
	(cd "curl-$CURL_VERSION" && ./configure --prefix=/work/curl-root --disable-shared --enable-static \
		--with-openssl --with-zlib --without-ca-bundle --without-ca-path --without-ca-fallback \
		--without-libpsl --without-brotli --without-zstd --without-libidn2 --without-nghttp2 \
		--without-nghttp3 --without-ngtcp2 --without-libssh2 --without-libssh --disable-ldap --disable-ldaps \
		--disable-ftp --disable-file --disable-dict --disable-telnet --disable-tftp --disable-pop3 \
		--disable-imap --disable-smtp --disable-gopher --disable-mqtt --disable-rtsp \
		--disable-manual --disable-docs >/work/curl-configure.log &&
		make -j"$(nproc)" >/work/curl-make.log && make install >/dev/null)

	# git: the prefix and the shell are compiled in; make itself runs recipes with SHELL_PATH,
	# so it exists as a link to the builder's shell while building and is not installed.
	fetch "https://mirrors.edge.kernel.org/pub/software/scm/git/git-$GIT_VERSION.tar.xz" git.tar.xz
	verify "$GIT_SHA256" git.tar.xz
	tar xf git.tar.xz
	mkdir -p "$FIXED/libexec" && ln -s /bin/sh "$FIXED/libexec/sh"
	curl_libs=$(/work/curl-root/bin/curl-config --static-libs)
	set -- "prefix=$FIXED" "gitexecdir=$FIXED/libexec/git-core" "SHELL_PATH=$FIXED/libexec/sh" \
		NO_GETTEXT=1 NO_PERL=1 NO_PYTHON=1 NO_TCLTK=1 NO_EXPAT=1 NO_RUST=1 NO_REGEX=NeedsStartEnd \
		CURLDIR=/work/curl-root "CURL_LDFLAGS=$curl_libs" LDFLAGS=-static "CFLAGS=-O2 -g0"
	(cd "git-$GIT_VERSION" && make -j"$(nproc)" "$@" >/work/git-make.log &&
		make strip "$@" >/work/git-strip.log &&
		make install DESTDIR=/out "$@" >/work/git-install.log)

	# OpenSSH: the ssh client only.
	# Known OpenSSH build warnings: "no manpage formatter found" (no manuals are built)
	# and "ignoring prerequisites on suffix rule definition" (its own Makefile).
	fetch "https://cdn.openbsd.org/pub/OpenBSD/OpenSSH/portable/openssh-$SSH_VERSION.tar.gz" ssh.tar.gz
	got=$(openssl dgst -sha256 -binary ssh.tar.gz | openssl base64)
	[ "$got" = "$SSH_SHA256_B64" ] || {
		echo "openssh checksum mismatch: $got"
		exit 1
	}
	sshdir=$(tar tzf ssh.tar.gz | head -1 | cut -d/ -f1)
	tar xf ssh.tar.gz
	(cd "$sshdir" && ./configure --prefix=/work/ssh-root --with-ldflags=-static \
		--without-pam --without-selinux --with-ssl-engine=no >/work/ssh-configure.log &&
		make -j"$(nproc)" ssh >/work/ssh-make.log && strip ssh)
	cp "$sshdir/ssh" /out/bin/ssh

	# The platform CLIs: the official release archive, checked against the published checksum.
	case $arch in
	amd64) gh_sha=$GH_SHA256_AMD64 ;;
	arm64) gh_sha=$GH_SHA256_ARM64 ;;
	esac
	fetch "https://github.com/cli/cli/releases/download/v$GH_VERSION/gh_${GH_VERSION}_linux_${arch}.tar.gz" gh.tar.gz
	verify "$gh_sha" gh.tar.gz
	tar xzf gh.tar.gz
	cp "gh_${GH_VERSION}_linux_${arch}/bin/gh" /out/libexec/gh

	# Move git's tree to the output root: bin/git only, everything else in libexec and share.
	mv "/out$FIXED/bin/git" /out/bin/git
	mv "/out$FIXED/libexec/git-core" /out/libexec/git-core
	mv "/out$FIXED/share/git-core" /out/share/git-core
	rm -r "/out/opt"
	cp /bin/busybox.static /out/libexec/sh
	strip /out/libexec/sh
	cp /etc/ssl/certs/ca-certificates.crt /out/etc/ca-certificates.crt

	# The tree holds no symbolic link: a link becomes another name of the file it pointed at.
	find /out -type l | while read -r link; do
		target=$(readlink -f "$link")
		rm "$link"
		ln "$target" "$link"
	done
	chmod -R go-w /out
	chown -R "$HOST_UID:$HOST_GID" /out
}

# Layout problems of the tree at $1, one per line on standard output.
layout_problems() {
	dir=$1
	for f in bin/git bin/ssh libexec/sh libexec/git-core/git-remote-https; do
		if [ ! -e "$dir/$f" ]; then
			echo "missing: $f"
		elif [ ! -f "$dir/$f" ] || [ ! -x "$dir/$f" ]; then
			echo "not an executable file: $f"
		fi
	done
	for cli in $CLIS; do
		for f in "bin/$cli" "libexec/$cli"; do
			if [ ! -e "$dir/$f" ]; then
				echo "missing: $f"
			elif [ ! -f "$dir/$f" ] || [ ! -x "$dir/$f" ]; then
				echo "not an executable file: $f"
			fi
		done
	done
	for f in libexec/git-core share/git-core/templates; do
		[ -d "$dir/$f" ] || echo "missing directory: $f"
	done
	if [ ! -e "$dir/etc/ca-certificates.crt" ]; then
		echo "missing: etc/ca-certificates.crt"
	elif [ ! -s "$dir/etc/ca-certificates.crt" ]; then
		echo "empty file: etc/ca-certificates.crt"
	fi
	find "$dir" -type l | while read -r link; do
		echo "symbolic link: ${link#"$dir"/}"
	done
}

# ELF problems of the tree at $1 for architecture $2, found with file(1) in the pinned image.
elf_problems() {
	dir=$1
	arch=$2
	case $arch in
	amd64) want="x86-64" ;;
	arm64) want="ARM aarch64" ;;
	esac
	listing=$(docker run --rm -v "$dir":/mnt:ro "$ALPINE_IMAGE" sh -c \
		'apk add --no-cache file >/dev/null 2>&1 && find /mnt -type f -exec file {} +') ||
		{
			echo "cannot inspect the ELF files: the inspection container failed"
			return 0
		}
	printf '%s\n' "$listing" | while IFS= read -r line; do
		case $line in
		*:*" ELF "*) ;;
		*) continue ;;
		esac
		name=${line%%:*}
		name=${name#/mnt/}
		case $line in
		*"statically linked"* | *"static-pie linked"*) ;;
		*) echo "not static: $name" ;;
		esac
		case $line in
		*"$want"*) ;;
		*) echo "not for $arch: $name" ;;
		esac
	done
}

# run_problems runs the programs of the tree at $1 from a read-only mount at /opt/deepflow.
run_problems() {
	dir=$1
	script=$(
		cat <<'PROBE'
run() {
	n=$1
	shift
	if o=$("$@" 2>&1); then s=ok; else s=fail; fi
	printf "%s %s %s\n" "$s" "$n" "$(printf "%s" "$o" | head -n 1)"
}
run git-version /opt/deepflow/bin/git --version
run git-exec-path /opt/deepflow/bin/git --exec-path
run ssh /opt/deepflow/bin/ssh -V
run sh /opt/deepflow/libexec/sh -c true
PROBE
	)
	for cli in $CLIS; do
		script="$script
run cli-$cli /opt/deepflow/libexec/$cli --version"
	done
	out=$(docker run --rm -v "$dir":"$FIXED":ro "$ALPINE_IMAGE" sh -c "$script") || {
		echo "cannot run the programs: the container failed"
		return 0
	}
	printf '%s\n' "$out" | while read -r status name rest; do
		case $status in
		ok) ;;
		*)
			echo "fails to run: $name: $rest"
			continue
			;;
		esac
		case $name in
		git-version)
			v=${rest#git version }
			major=${v%%.*}
			minor=${v#*.}
			minor=${minor%%.*}
			minor=${minor%%[!0-9]*}
			case $major$minor in
			*[!0-9]* | "") echo "git version not understood: $rest" ;;
			*)
				if [ "$major" -lt "$GIT_MIN_MAJOR" ] ||
					{ [ "$major" -eq "$GIT_MIN_MAJOR" ] && [ "$minor" -lt "$GIT_MIN_MINOR" ]; }; then
					echo "git is older than $GIT_MIN_MAJOR.$GIT_MIN_MINOR: $rest"
				fi
				;;
			esac
			;;
		git-exec-path)
			[ "$rest" = "$FIXED/libexec/git-core" ] || echo "git exec path is $rest, want $FIXED/libexec/git-core"
			;;
		esac
	done
}

cmd_check() {
	layout_only=no
	dir=""
	arch=""
	for a in "$@"; do
		case $a in
		--layout-only) layout_only=yes ;;
		-*) usage "unknown option: $a" ;;
		*)
			if [ -z "$dir" ]; then
				dir=$a
			elif [ -z "$arch" ]; then
				arch=$a
			else
				usage "too many arguments"
			fi
			;;
		esac
	done
	if [ -z "$dir" ] || [ -z "$arch" ]; then
		usage "check needs <dir> and <arch>"
	fi
	valid_arch "$arch" || usage "unknown architecture: $arch"
	[ -d "$dir" ] || die "not a directory: $dir"
	dir=$(CDPATH='' cd -- "$dir" && pwd -P)

	problems=$(layout_problems "$dir")
	if [ "$layout_only" = no ]; then
		command -v docker >/dev/null 2>&1 || die "docker is needed for the full check (use --layout-only for the file tree alone)"
		if [ -z "$problems" ]; then
			elf=$(elf_problems "$dir" "$arch")
			[ -z "$elf" ] || problems=$elf
		fi
		if [ -z "$problems" ] && [ "$arch" = "$(host_arch)" ]; then
			problems=$(run_problems "$dir")
		fi
	fi
	if [ -n "$problems" ]; then
		echo "bundle check failed for $dir:" >&2
		printf '%s\n' "$problems" | sed 's/^/  /' >&2
		exit 1
	fi
	echo "bundle check passed for $dir ($arch, $([ "$layout_only" = yes ] && echo layout only || echo full))"
}

cmd_build() {
	[ "$#" -eq 2 ] || usage "build needs <out-dir> and <arch>"
	out=$1
	arch=$2
	valid_arch "$arch" || usage "unknown architecture: $arch"
	can_run_arch "$arch" || die "this host cannot run linux/$arch containers (no emulator registered); build $arch on a $arch host"
	command -v docker >/dev/null 2>&1 || die "docker is needed to build"
	if [ -e "$out" ] && { [ ! -d "$out" ] || [ -n "$(ls -A "$out")" ]; }; then
		die "output directory is not empty: $out"
	fi
	mkdir -p "$out"
	out=$(CDPATH='' cd -- "$out" && pwd -P)
	here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd -P)
	root=$(dirname -- "$here")

	docker run --rm --platform "linux/$arch" -e HOST_UID="$(id -u)" -e HOST_GID="$(id -g)" \
		-v "$out":/out -v "$here/bundle.sh":/bundle.sh:ro "$ALPINE_IMAGE" sh /bundle.sh --inside "$arch" ||
		die "the build container failed"

	first=""
	for cli in $CLIS; do
		if [ -z "$first" ]; then
			first=$cli
			CGO_ENABLED=0 GOOS=linux GOARCH=$arch "$here/with-tmpdir.sh" \
				go -C "$root" build -trimpath -o "$out/bin/$cli" ./cmd/deepflow-cli-wrapper ||
				die "cannot build the platform CLI wrapper"
		else
			cp "$out/bin/$first" "$out/bin/$cli"
		fi
	done
	echo "bundle built in $out ($arch)"
}

[ "$#" -ge 1 ] || usage "a command is needed"
command=$1
shift
case $command in
build) cmd_build "$@" ;;
check) cmd_check "$@" ;;
--inside)
	if [ "$#" -ne 1 ] || [ -z "${HOST_UID:-}" ] || [ -z "${HOST_GID:-}" ]; then
		usage "--inside is for the build container"
	fi
	build_inside "$1"
	;;
*) usage "unknown command: $command" ;;
esac

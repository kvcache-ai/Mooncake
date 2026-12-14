#!/bin/bash
# Copyright 2024 KVCache.AI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Color definitions
GREEN="\033[0;32m"
BLUE="\033[0;34m"
YELLOW="\033[0;33m"
RED="\033[0;31m"
NC="\033[0m" # No Color

# Configuration
REPO_ROOT=`pwd`
GITHUB_PROXY=${GITHUB_PROXY:-"https://github.com"}
GOVER=1.26.10
GO_INSTALL_PREFIX=${MOONCAKE_GO_INSTALL_PREFIX:-/usr/local}
OS_RELEASE_FILE=${OS_RELEASE_FILE:-/etc/os-release}

# Function to print section headers
print_section() {
    echo -e "\n${BLUE}=== $1 ===${NC}"
}

# Function to print success messages
print_success() {
    echo -e "${GREEN}✓ $1${NC}"
}

# Function to print error messages and exit
print_error() {
    echo -e "${RED}✗ ERROR: $1${NC}"
    exit 1
}

# Function to check command success
check_success() {
    if [ $? -ne 0 ]; then
        print_error "$1"
    fi
}

# Install MessagePack C++ from the pinned source on openEuler.
install_msgpack_from_source() (
    local msgpack_tag="cpp-6.1.1"
    local expected_commit="44c0f705c9a60217d7e07de844fb13ce4c1c1e6e"
    local include_dir="/usr/local/include"
    local source_dir="$1"
    local work_dir actual_commit source_status installed_version

    if [ -z "$source_dir" ] && [ -f "$include_dir/msgpack.hpp" ] &&
        [ -f "$include_dir/msgpack/version_master.hpp" ]; then
        installed_version=$(awk '/^#define MSGPACK_VERSION_(MAJOR|MINOR|REVISION)[[:space:]]/ { print $3 }' \
            "$include_dir/msgpack/version_master.hpp")
        if [ "$installed_version" = $'6\n1\n1' ]; then
            print_success "MessagePack C++ 6.1.1 is already installed"
            return 0
        fi
    fi

    print_section "Installing MessagePack C++ from source"
    work_dir=$(mktemp -d) || print_error "Failed to create temporary directory"
    trap 'rm -rf -- "$work_dir"' EXIT

    if [ -n "$source_dir" ]; then
        [ -e "$source_dir/.git" ] || \
            print_error "MSGPACK_SOURCE_DIR must be a msgpack-c Git checkout: $source_dir"
        source_status=$(git -C "$source_dir" status --porcelain --untracked-files=all) || \
            print_error "Failed to inspect msgpack-c checkout: $source_dir"
        [ -z "$source_status" ] || \
            print_error "MSGPACK_SOURCE_DIR must point to a clean Git checkout: $source_dir"
    else
        source_dir="$work_dir/msgpack-c"
        git clone --depth 1 --branch "$msgpack_tag" \
            "${GITHUB_PROXY%/}/msgpack/msgpack-c.git" "$source_dir" || \
            print_error "Failed to clone msgpack-c. Set MSGPACK_SOURCE_DIR to a clean checkout of $msgpack_tag to skip the download."
    fi

    actual_commit=$(git -C "$source_dir" rev-parse HEAD) || \
        print_error "Failed to read the msgpack-c commit: $source_dir"
    [ "$actual_commit" = "$expected_commit" ] || \
        print_error "Unexpected msgpack-c commit: $actual_commit (expected $expected_commit)"

    cmake -S "$source_dir" -B "$work_dir/build" \
        -DCMAKE_INSTALL_PREFIX=/usr/local \
        -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
        -DMSGPACK_BUILD_DOCS=OFF \
        -DMSGPACK_BUILD_EXAMPLES=OFF \
        -DMSGPACK_BUILD_TESTS=OFF || print_error "Failed to configure msgpack-c"
    cmake --build "$work_dir/build" --parallel "$(nproc)" || \
        print_error "Failed to build msgpack-c"
    cmake --install "$work_dir/build" || print_error "Failed to install msgpack-c"

    [ -f "$include_dir/msgpack.hpp" ] || \
        print_error "MessagePack header installation verification failed"
    print_success "MessagePack C++ installed successfully"
    exit 0
)

# Detect ScaleFabric SHCA (shca-tools).
has_shca_tools() {
    if command -v dpkg-query >/dev/null 2>&1; then
        dpkg-query -W -f='${Status}' shca-tools 2>/dev/null | grep -q "install ok installed"
        return $?
    fi
    if command -v rpm >/dev/null 2>&1; then
        rpm -q shca-tools >/dev/null 2>&1
        return $?
    fi
    return 1
}

read_os_release_value() {
    local key="$1"
    awk -F= -v key="$key" '
        $1 == key {
            value = $0
            sub(/^[^=]*=/, "", value)
            gsub(/^"|"$/, "", value)
            print value
            exit
        }
    ' "$OS_RELEASE_FILE"
}

# Function to detect OS
detect_os() {
    if [ -f "$OS_RELEASE_FILE" ]; then
        ID=$(read_os_release_value ID)
        VERSION_ID=$(read_os_release_value VERSION_ID)
        OS=$(echo "$ID" | tr '[:upper:]' '[:lower:]')
        OS_VERSION=$VERSION_ID
    elif [ -f /etc/redhat-release ]; then
        OS="centos"
    else
        print_error "Cannot detect OS. Supported OS: Ubuntu, Debian, CentOS, RHEL, Rocky, AlmaLinux, EulerOS, openEuler, and Kylin."
    fi

    echo -e "${GREEN}Detected OS: $OS ${OS_VERSION:-unknown}${NC}"
}

if [ $(id -u) -ne 0 ]; then
	print_error "Require root permission, try sudo ./dependencies.sh"
fi

# Parse command line arguments
SKIP_CONFIRM=false
INSTALL_SPDK=false
SKIP_SUBMODULES=false
for arg in "$@"; do
    case $arg in
        -y|--yes)
            SKIP_CONFIRM=true
            ;;
        --with-spdk)
            INSTALL_SPDK=true
            ;;
        --skip-submodules)
            SKIP_SUBMODULES=true
            ;;
        -h|--help)
            echo -e "${YELLOW}Mooncake Dependencies Installer${NC}"
            echo -e "Usage: ./dependencies.sh [OPTIONS]"
            echo -e "\nOptions:"
            echo -e "  -y, --yes       Skip confirmation and install all dependencies"
            echo -e "  --with-spdk     Install SPDK for NVMe-oF support"
            echo -e "  --skip-submodules  Install dependencies without initializing Git submodules"
            echo -e "  -h, --help      Show this help message and exit"
            echo -e "\nEnvironment (openEuler):"
            echo -e "  MSGPACK_SOURCE_DIR  Clean Git checkout of msgpack-c cpp-6.1.1 (skip its download)"
            exit 0
            ;;
    esac
done

# Print welcome message
echo -e "${YELLOW}Mooncake Dependencies Installer${NC}"
echo -e "This script will install all required dependencies for Mooncake."
echo -e "The following components will be installed:"
echo -e "  - System packages (build tools, libraries)"
if [ "$SKIP_SUBMODULES" = false ]; then
    echo -e "  - Git submodules (pybind11)"
fi
echo -e "  - Go $GOVER"
if [ "$INSTALL_SPDK" = true ]; then
    echo -e "  - SPDK (for NVMe-oF support)"
fi
echo

# Ask for confirmation unless -y flag is used
if [ "$SKIP_CONFIRM" = false ]; then
    read -p "Do you want to continue? [Y/n] " -n 1 -r
    echo
    if [[ ! $REPLY =~ ^[Yy]$ ]] && [[ ! $REPLY = "" ]]; then
        echo -e "${YELLOW}Installation cancelled.${NC}"
        exit 0
    fi
fi

# Detect OS
detect_os

# Update package lists
print_section "Updating package lists"
if [ "$OS" = "ubuntu" ] || [ "$OS" = "debian" ]; then
    apt-get update
    check_success "Failed to update package lists"
elif [ "$OS" = "centos" ] || [ "$OS" = "rhel" ] || [ "$OS" = "rocky" ] || [ "$OS" = "almalinux" ] || [ "$OS" = "euleros" ] || [ "$OS" = "openeuler" ] || [ "$OS" = "kylin" ]; then
    yum install -y dnf-plugins-core epel-release || true
    yum config-manager --set-enabled powertools || yum config-manager --set-enabled crb || true
    yum clean all
    yum makecache
    check_success "Failed to update package lists"
else
    print_error "Unsupported OS: $OS"
fi

# Install system packages
print_section "Installing system packages"
echo -e "${YELLOW}This may take a few minutes...${NC}"

if [ "$OS" = "ubuntu" ] || [ "$OS" = "debian" ]; then
    SYSTEM_PACKAGES="build-essential \
                     cmake \
                     ninja-build \
                     git \
                     wget \
                     unzip \
                     libibverbs-dev \
                     libgoogle-glog-dev \
                     libjsoncpp-dev \
                     libunwind-dev \
                     libnuma-dev \
                     libpython3-dev \
                     libssl-dev \
                     libgrpc-dev \
                     libgrpc++-dev \
                     libprotobuf-dev \
                     libyaml-cpp-dev \
                     protobuf-compiler-grpc \
                     libcurl4-openssl-dev \
                     libhiredis-dev \
                     liburing-dev \
                     libjemalloc-dev \
                     libmsgpack-dev \
                     libzmq3-dev \
                     libzstd-dev \
                     libasio-dev \
                     libxxhash-dev \
                     libcli11-dev \
                     pkg-config \
                     patchelf \
                     libc6-dev \
                     libc-bin"

    # ScaleFabric SHCA (shca-tools) ships its own libibverbs headers/libs; installing
    # libibverbs-dev conflicts with it.
    if has_shca_tools; then
        SYSTEM_PACKAGES=$(echo $SYSTEM_PACKAGES | sed 's/libibverbs-dev//g')
        echo -e "${GREEN}shca-tools package detected. Skipping libibverbs-dev (provided by shca-tools); build with -DUSE_SHCA=ON to enable SHCA support.${NC}"
    fi

    # Since Ubuntu 26.04, libmsgpack-dev is a transitional package for the C-only
    # libmsgpack-c-dev, so msgpack.hpp needs libmsgpack-cxx-dev. Ubuntu 22.04 has no
    # libmsgpack-cxx-dev and ships msgpack.hpp in libmsgpack-dev.
    if apt-cache show libmsgpack-cxx-dev > /dev/null 2>&1; then
        SYSTEM_PACKAGES="$SYSTEM_PACKAGES libmsgpack-cxx-dev"
    fi

    apt-get install -y $SYSTEM_PACKAGES
    check_success "Failed to install system packages"

elif [ "$OS" = "centos" ] || [ "$OS" = "rhel" ] || [ "$OS" = "rocky" ] || [ "$OS" = "almalinux" ] || [ "$OS" = "euleros" ] || [ "$OS" = "openeuler" ]; then
    SYSTEM_PACKAGES="@development \
                     cmake \
                     ninja-build \
                     git \
                     wget \
                     rdma-core-devel \
                     glog-devel \
                     gflags-devel \
                     jsoncpp-devel \
                     libunwind-devel \
                     numactl-devel \
                     python3-devel \
                     openssl-devel \
                     protobuf-devel \
                     yaml-cpp-devel \
                     libcurl-devel \
                     hiredis-devel \
                     liburing-devel \
                     jemalloc-devel \
                     zeromq-devel \
                     libzstd-devel \
                     pkgconf-pkg-config \
                     elfutils-libelf-devel \
                     patchelf  \
                     xxhash-devel \
                     libbsd-devel"

    # Same SHCA conflict on RHEL-family: skip rdma-core-devel when shca-tools is present.
    if has_shca_tools; then
        SYSTEM_PACKAGES=$(echo $SYSTEM_PACKAGES | sed 's/rdma-core-devel//g')
        echo -e "${GREEN}shca-tools package detected. Skipping rdma-core-devel (provided by shca-tools).${NC}"
    fi

    if [ "$OS" = "openeuler" ]; then
        SYSTEM_PACKAGES="$SYSTEM_PACKAGES cppzmq-devel"
    else
        SYSTEM_PACKAGES="$SYSTEM_PACKAGES msgpack-devel"
    fi

    yum install -y $SYSTEM_PACKAGES
    check_success "Failed to install system packages"
    # The TENT CLI needs CLI11 headers; some releases do not package them.
    yum install -y cli11-devel || echo -e "${YELLOW}cli11-devel is not available; install CLI11 headers manually to build the TENT CLI.${NC}"

elif [ "$OS" = "kylin" ]; then
    SYSTEM_PACKAGES="@development \
                     cmake \
                     ninja-build \
                     git \
                     wget \
                     rdma-core-devel \
                     glog-devel \
                     gflags-devel \
                     jsoncpp-devel \
                     libunwind-devel \
                     numactl-devel \
                     python3-devel \
                     openssl-devel \
                     protobuf-devel \
                     yaml-cpp-devel \
                     libcurl-devel \
                     hiredis-devel \
                     liburing-devel \
                     jemalloc-devel \
                     msgpack-devel \
                     libzstd-devel \
                     pkgconf-pkg-config \
                     elfutils-libelf-devel \
                     patchelf  \
                     xxhash-devel \
                     libbsd-devel"

    if [ -z "${KYLIN_EPKL_URL:-}" ]; then
        KYLIN_NKVERS_OUTPUT=""
        if command -v nkvers >/dev/null 2>&1; then
            KYLIN_NKVERS_OUTPUT=$(nkvers 2>/dev/null)
        fi

        KYLIN_VERSION=${KYLIN_VERSION:-$(printf '%s\n' "$KYLIN_NKVERS_OUTPUT" | sed -nE 's/.*release[[:space:]]+(V[0-9]+).*/\1/p' | head -n 1)}
        KYLIN_VERSION=${KYLIN_VERSION:-$OS_VERSION}
        case "$KYLIN_VERSION" in
            V*) ;;
            [0-9]*) KYLIN_VERSION="V${KYLIN_VERSION}" ;;
        esac

        KYLIN_EPKL_RELEASE=${KYLIN_EPKL_RELEASE:-$(printf '%s\n' "$KYLIN_NKVERS_OUTPUT" | sed -nE 's/.*release[[:space:]]+V[0-9]+[[:space:]]+([0-9]{4})\/.*/\1/p' | head -n 1)}
        if [ -z "$KYLIN_VERSION" ] || [ -z "$KYLIN_EPKL_RELEASE" ]; then
            print_error "Cannot detect Kylin release. Set KYLIN_EPKL_URL or KYLIN_EPKL_RELEASE explicitly."
        fi

        KYLIN_EPKL_URL="https://eps-server.openkylin.top/NS/${KYLIN_VERSION}/${KYLIN_EPKL_RELEASE}/EPKL/main/$(uname -m)/"
    fi
    dnf --repofrompath="kylin-epkl,$KYLIN_EPKL_URL" \
        --setopt=kylin-epkl.gpgkey=file:///etc/pki/rpm-gpg/RPM-GPG-KEY-kylin \
        --enablerepo=kylin-epkl install -y $SYSTEM_PACKAGES
    check_success "Failed to install system packages"
    dnf --repofrompath="kylin-epkl,$KYLIN_EPKL_URL" \
        --setopt=kylin-epkl.gpgkey=file:///etc/pki/rpm-gpg/RPM-GPG-KEY-kylin \
        --enablerepo=kylin-epkl install -y cli11-devel || echo -e "${YELLOW}cli11-devel is not available; install CLI11 headers manually to build the TENT CLI.${NC}"
else
    print_error "Unsupported OS: $OS"
fi

print_success "System packages installed successfully"

if [ "$OS" = "openeuler" ]; then
    install_msgpack_from_source "${MSGPACK_SOURCE_DIR:-}" || exit 1
fi

# Initialize and update git submodules
print_section "Initializing Git Submodules"

# Docker installs dependencies before copying the source and initializes
# submodules afterwards. Other callers initialize submodules here by default.
if [ "$SKIP_SUBMODULES" = true ]; then
    echo -e "${YELLOW}Skipping Git submodule initialization (--skip-submodules).${NC}"
elif [ -f "${REPO_ROOT}/.gitmodules" ]; then
    echo "Enter repository root: ${REPO_ROOT}"
    cd "${REPO_ROOT}"
    check_success "Failed to change to repository root directory"

    echo "Initializing git submodules..."
    git submodule sync --recursive
    check_success "Failed to sync git submodules"
    git submodule update --init --recursive
    check_success "Failed to initialize git submodules"

    print_success "Git submodules initialized and updated successfully"
else
    echo -e "${YELLOW}No .gitmodules file found. Skipping...${NC}"
    exit 1
fi

print_section "Verifying essential build tools"

# Verify getconf and ldd (required for glibc version detection in build_wheel.sh)
if [ "$OS" = "ubuntu" ] || [ "$OS" = "debian" ]; then
    if ! command -v getconf >/dev/null 2>&1; then
        print_error "getconf not found after installing system packages. This should not happen."
    fi
    if ! command -v ldd >/dev/null 2>&1; then
        print_error "ldd not found after installing system packages. This should not happen."
    fi
    print_success "getconf found: $(getconf --version 2>&1 | head -1)"
    print_success "ldd found: $(ldd --version 2>&1 | head -1)"
fi

print_section "Installing Go $GOVER"

USED_CN_MIRROR=false

install_go() {
    ARCH=$(uname -m)
    if [ "$ARCH" = "aarch64" ]; then
        ARCH="arm64"
    elif [ "$ARCH" = "x86_64" ]; then
        ARCH="amd64"
    else
        echo "Unsupported architecture: $ARCH"
        exit 1
    fi

    GO_TARBALL="go$GOVER.linux-$ARCH.tar.gz"

    # Try multiple download mirrors with fallback
    GO_DOWNLOAD_URLS=(
        "https://go.dev/dl/${GO_TARBALL}"
        "https://golang.google.cn/dl/${GO_TARBALL}"
        "https://mirrors.aliyun.com/golang/${GO_TARBALL}"
    )

    DOWNLOAD_SUCCESS=false
    for url in "${GO_DOWNLOAD_URLS[@]}"; do
        echo "Downloading Go $GOVER from ${url}..."
        if wget -q --show-progress --timeout=30 --tries=2 -O "${GO_TARBALL}" "${url}"; then
            DOWNLOAD_SUCCESS=true
            if [[ "$url" != "https://go.dev/dl/${GO_TARBALL}" ]]; then
                USED_CN_MIRROR=true
            fi
            print_success "Downloaded Go $GOVER from ${url}"
            break
        else
            echo -e "${YELLOW}Failed to download from ${url}, trying next mirror...${NC}"
            rm -f "${GO_TARBALL}"
        fi
    done

    if [ "$DOWNLOAD_SUCCESS" = false ]; then
        print_error "Failed to download Go $GOVER from all mirrors"
    fi

    echo "Installing Go $GOVER..."
    mkdir -p "$GO_INSTALL_PREFIX" && tar -C "$GO_INSTALL_PREFIX" -xzf "${GO_TARBALL}"
    check_success "Failed to install Go $GOVER"

    rm -f "${GO_TARBALL}"
    check_success "Failed to clean up Go installation file"

    print_success "Go $GOVER installed successfully"
}

GO_VERSION=""
if command -v go &> /dev/null; then
    GO_VERSION=$(go version | awk '{print $3}')
fi

if [[ "$GO_VERSION" == "go$GOVER" ]]; then
    echo -e "${YELLOW}Go $GOVER is already installed. Skipping...${NC}"
else
    if [ -n "$GO_VERSION" ]; then
        echo -e "${YELLOW}Found Go $GO_VERSION. Will install Go $GOVER...${NC}"
    fi
    install_go

    GO_BIN_DIR="$GO_INSTALL_PREFIX/go/bin"
    # CI can pass its path file to make the new Go available in later steps.
    if [ -n "${MOONCAKE_GO_PATH_FILE:-}" ]; then
        printf '%s\n' "$GO_BIN_DIR" >> "$MOONCAKE_GO_PATH_FILE"
        check_success "Failed to register the Go binary directory for CI"
    else
        GO_PATH_ENTRY=$(printf 'export PATH=%q:"$PATH"' "$GO_BIN_DIR")
        if ! grep -Fqx "$GO_PATH_ENTRY" ~/.bashrc 2>/dev/null; then
            echo -e "${YELLOW}Adding Go to your PATH in ~/.bashrc${NC}"
            printf '%s\n' "$GO_PATH_ENTRY" >> ~/.bashrc
            echo -e "${YELLOW}Please run 'source ~/.bashrc' or start a new terminal to use Go${NC}"
        fi
    fi
fi

# Set GOPROXY only if Go download fell back to a CN mirror
if [ "$USED_CN_MIRROR" = true ] && [ -z "$GOPROXY" ]; then
    export GOPROXY=https://goproxy.cn,https://goproxy.io,direct
    echo -e "${YELLOW}Detected restricted network (Go was downloaded from a CN mirror).${NC}"
    echo -e "${YELLOW}GOPROXY set to: ${GOPROXY}${NC}"
    if ! grep -q "export GOPROXY=" ~/.bashrc 2>/dev/null; then
        echo 'export GOPROXY=https://goproxy.cn,https://goproxy.io,direct' >> ~/.bashrc
        echo -e "${YELLOW}GOPROXY added to ~/.bashrc for future sessions${NC}"
    fi
elif [ -n "$GOPROXY" ]; then
    echo -e "${GREEN}GOPROXY already set to: ${GOPROXY}${NC}"
fi

# Install SPDK if requested
if [ "$INSTALL_SPDK" = true ]; then
    print_section "Installing SPDK"

    if [ "$OS" = "ubuntu" ] || [ "$OS" = "debian" ]; then
        apt-get install -y libelf-dev
        check_success "Failed to install NoF dependencies"
    fi

    cd "${REPO_ROOT}/extern"
    check_success "Failed to change to extern directory"

    # Remove existing SPDK if present
    if [ -d "spdk" ]; then
        echo -e "${YELLOW}SPDK directory already exists. Removing for fresh install...${NC}"
        rm -rf spdk
        check_success "Failed to remove existing SPDK directory"
    fi

    # Clone SPDK
    echo "Cloning SPDK from ${GITHUB_PROXY}/spdk/spdk.git..."
    git clone ${GITHUB_PROXY}/spdk/spdk.git
    check_success "Failed to clone SPDK"

    cd spdk
    check_success "Failed to change to SPDK directory"

    # Checkout specific version
    echo "Checking out SPDK version v23.01.1..."
    git checkout v23.01.1
    check_success "Failed to checkout SPDK version v23.01.1"

    # Initialize submodules
    echo "Initializing SPDK submodules..."
    git submodule update --init
    check_success "Failed to initialize SPDK submodules"

    # Install SPDK dependencies
    echo "Installing SPDK dependencies..."
    ./scripts/pkgdep.sh --rdma
    check_success "Failed to install SPDK RDMA dependencies"

    # Configure SPDK with RDMA support
    echo "Configuring SPDK with RDMA support..."
    ./configure --with-rdma
    check_success "Failed to configure SPDK"

    # Build SPDK
    echo "Building SPDK (using $(nproc) cores)..."
    make -j$(nproc)
    check_success "Failed to build SPDK"

    # Install SPDK
    echo "Installing SPDK..."
    make install
    check_success "Failed to install SPDK"

    # Copy DPDK libraries to system library path
    if ls dpdk/build/lib/*.a >/dev/null 2>&1; then
        echo "Copying DPDK libraries to /usr/local/lib..."
        cp dpdk/build/lib/*.a /usr/local/lib/
        check_success "Failed to copy DPDK libraries"
    fi

    print_success "SPDK installed successfully"
    cd "${REPO_ROOT}"
fi

# Return to the repository root
cd "${REPO_ROOT}"

# Print summary
print_section "Installation Complete"
echo -e "${GREEN}All dependencies have been successfully installed!${NC}"
echo -e "The following components were installed:"
echo -e "  ${GREEN}✓${NC} System packages"
if [ "$SKIP_SUBMODULES" = false ]; then
    echo -e "  ${GREEN}✓${NC} Git submodules"
fi
echo -e "  ${GREEN}✓${NC} Go $GOVER"
if [ "$INSTALL_SPDK" = true ]; then
    echo -e "  ${GREEN}✓${NC} SPDK (v23.01.1)"
fi
echo
echo -e "You can now build and run Mooncake."
echo -e "${YELLOW}Note: You may need to restart your terminal or run 'source ~/.bashrc' to use Go.${NC}"

if [ "$INSTALL_SPDK" = true ]; then
    echo -e "${YELLOW}Note: SPDK requires hugepages and RDMA configuration. Please refer to SPDK documentation for setup.${NC}"
fi

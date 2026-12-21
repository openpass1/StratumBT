# Pin the 2.0 disk_interface ABI, independently of vcpkg's 2.1 port.
vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO arvidn/libtorrent
    REF "v${VERSION}"
    SHA512 68b3d9d59c87623073ca79266872f7359c61b33c5c89bca5338cbbf18fe2f559b48276d053e0034a9f80595ddd6ba6f18a60ba06acdc8c3a7583e0f2d481516d
)
vcpkg_from_github(
    OUT_SOURCE_PATH SIGNAL_PATH
    REPO arvidn/try_signal
    REF 105cce59972f925a33aa6b1c3109e4cd3caf583d
    SHA512 4a0090755831e0e4a1930817345fa5934144421d9a9d710fe8ed3712233fa2fa037fc0e0d4f88b7cc8fb1bc05fe2d55372af1ff47d6fbf5208e03f45f2a424e4
)
file(COPY "${SIGNAL_PATH}/" DESTINATION "${SOURCE_PATH}/deps/try_signal")
vcpkg_cmake_configure(SOURCE_PATH "${SOURCE_PATH}"
    OPTIONS -Ddeprecated-functions=ON -Dstatic_runtime=OFF -DOPENSSL_USE_STATIC_LIBS=ON)
vcpkg_cmake_install()
vcpkg_cmake_config_fixup(PACKAGE_NAME LibtorrentRasterbar CONFIG_PATH lib/cmake/LibtorrentRasterbar)
vcpkg_fixup_pkgconfig()
vcpkg_install_copyright(FILE_LIST "${SOURCE_PATH}/LICENSE" "${SIGNAL_PATH}/LICENSE")

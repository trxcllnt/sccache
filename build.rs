use cfg_aliases::cfg_aliases;

fn main() {
    cfg_aliases! {
        // HTTP-based remote cache backends (excludes memcached and redis)
        any_http_remote: {
            any(
                feature = "azure",
                feature = "gcs",
                feature = "gha",
                feature = "s3",
                feature = "webdav",
                feature = "oss",
                feature = "cos"
            )
        },
        // All remote cache backends
        any_cache_remote: {
            any(
                any_http_remote,
                feature = "memcached",
                feature = "redis"
            )
        },
        // Distributed compilation features
        any_dist: {
            any(
                feature = "dist-client",
                feature = "dist-server"
            )
        },
        // Toolchain distribution is supported on x86_64/aarch64 Linux/FreeBSD/Windows
        dist_client_toolchains: {
            all(
                feature = "dist-client",
                any(
                    target_arch = "x86_64",
                    target_arch = "aarch64"
                ),
                any(
                    target_os = "linux",
                    target_os = "freebsd",
                    target_os = "windows"
                )
            )
        },
        // Only supported on x86_64/aarch64 Linux/FreeBSD machines
        sccache_dist_server: {
            all(
                feature = "dist-server",
                any(
                    target_arch = "x86_64",
                    target_arch = "aarch64"
                ),
                any(
                    target_os = "linux",
                    target_os = "freebsd"
                )
            )
        }
    }
}

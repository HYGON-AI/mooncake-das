import sys

from mooncake_store_multinode_test import __version__


def main():
    if len(sys.argv) <= 1 or sys.argv[1] in ("--version", "-V"):
        print("mooncake_store_multinode_test %s" % __version__)
        return 0
    from mooncake_store_multinode_test.driver.mcs_ctl import main as ctl_main
    return ctl_main()


if __name__ == "__main__":
    sys.exit(main())

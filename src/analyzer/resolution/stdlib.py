import sys

# Selected historical CPython names, keyed by the last minor release that shipped them.
# Sources: What's New in Python 3.9–3.13 (Removed), including PEP 594.
_HISTORICAL = {
    "3.9": frozenset({"formatter", "parser", "symbol"}),
    "3.10": frozenset({"binhex"}),
    "3.11": frozenset({"asynchat", "asyncore", "distutils", "imp", "smtpd"}),
    "3.12": frozenset(
        {
            "aifc",
            "audioop",
            "cgi",
            "cgitb",
            "chunk",
            "crypt",
            "imghdr",
            "lib2to3",
            "mailcap",
            "msilib",
            "nis",
            "nntplib",
            "ossaudiodev",
            "pipes",
            "sndhdr",
            "spwd",
            "sunau",
            "telnetlib",
            "uu",
            "xdrlib",
        }
    ),
}


def stdlib_inventory() -> dict[str, str]:
    """Recognize both runtime stdlib names and names removed from older releases."""
    historical = {
        module: version
        for version, modules in _HISTORICAL.items()
        for module in modules
    }
    version = f"{sys.version_info.major}.{sys.version_info.minor}"
    historical.update(dict.fromkeys(sys.stdlib_module_names, version))
    return historical

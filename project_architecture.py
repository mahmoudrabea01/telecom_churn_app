import os

EXCLUDED_DIRS = {
    ".venv",
    "__pycache__",
    ".git",
}

EXCLUDED_EXTENSIONS = {
    ".png",
}


def print_tree(root, prefix=""):
    entries = sorted(os.listdir(root))

    entries = [
        entry
        for entry in entries
        if entry not in EXCLUDED_DIRS
        and not (
            os.path.isfile(os.path.join(root, entry))
            and os.path.splitext(entry)[1].lower() in EXCLUDED_EXTENSIONS
        )
    ]

    for index, entry in enumerate(entries):
        path = os.path.join(root, entry)
        is_last = index == len(entries) - 1

        print(prefix + ("└── " if is_last else "├── ") + entry)

        if os.path.isdir(path):
            print_tree(path, prefix + ("    " if is_last else "│   "))


print_tree(".")

from huggingface_hub import HfFileSystem

fs = HfFileSystem()
root = "hf://buckets/HuggingFaceCode/stack-v3-full"

partitions = [
    "metadata",
    "contents/language=Python",
    "contents/language=TOML",
    "contents/language=INI",
    "contents/language=Text",
    "contents/language=YAML",
]

for partition in partitions:
    files = fs.glob(
        f"{root}/{partition}/*.parquet",
        detail=True,
    )

    size = sum(f["size"] for f in files.values())

    print(
        f"{partition:30} "
        f"{len(files):6} files "
        f"{size / 1e9:10.2f} GB"
    )

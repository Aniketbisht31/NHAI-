import re

def wc_map(file_name: str, content: str):
    """
    Word Count Map: Splits content into alphanumeric words and emits (word, "1").
    """
    words = re.findall(r'[a-zA-Z0-9]+', content)
    for word in words:
        yield word.lower(), "1"

def wc_reduce(key: str, values: list[str]) -> str:
    """
    Word Count Reduce: Sums up the count values.
    """
    total = sum(int(val) for val in values)
    return str(total)

def ii_map(file_name: str, content: str):
    """
    Inverted Index Map: Splits content into alphanumeric words and emits (word, file_name).
    """
    words = re.findall(r'[a-zA-Z0-9]+', content)
    # We strip path details to just get the basename of the file
    import os
    doc_name = os.path.basename(file_name)
    for word in words:
        yield word.lower(), doc_name

def ii_reduce(key: str, values: list[str]) -> str:
    """
    Inverted Index Reduce: Deduplicates and sorts the list of document names.
    """
    unique_docs = sorted(list(set(values)))
    return ",".join(unique_docs)

def get_job_functions(job_name: str):
    """
    Returns the map and reduce functions corresponding to the job name.
    """
    if job_name == "wordcount":
        return wc_map, wc_reduce
    elif job_name == "invertedindex":
        return ii_map, ii_reduce
    else:
        raise ValueError(f"Unknown job name: {job_name}")

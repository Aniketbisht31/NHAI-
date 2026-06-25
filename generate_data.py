import os
import random
import argparse

# List of words to generate semi-realistic paragraphs
WORDS = [
    "the", "of", "and", "a", "to", "in", "is", "you", "that", "it", "he", "was", 
    "for", "on", "are", "as", "with", "his", "they", "i", "at", "be", "this", 
    "have", "from", "or", "one", "had", "by", "word", "but", "not", "what", 
    "all", "were", "we", "when", "your", "can", "said", "there", "use", "an", 
    "each", "which", "she", "do", "how", "their", "if", "will", "up", "other", 
    "about", "out", "many", "then", "them", "these", "so", "some", "her", 
    "would", "make", "like", "him", "into", "time", "has", "look", "two", 
    "more", "write", "go", "see", "number", "no", "way", "could", "people", 
    "my", "than", "first", "water", "been", "call", "who", "oil", "its", "now", 
    "find", "long", "down", "day", "did", "get", "come", "made", "may", "part",
    "mapreduce", "grpc", "distributed", "systems", "heartbeat", "fault", "tolerance",
    "worker", "master", "speedup", "parallel", "concurrency", "python", "thread"
]

def generate_paragraph(word_count=50):
    return " ".join(random.choices(WORDS, k=word_count)) + "."

def generate_data(output_dir: str, num_files: int, size_mb: float):
    os.makedirs(output_dir, exist_ok=True)
    
    total_bytes_to_write = int(size_mb * 1024 * 1024)
    bytes_per_file = total_bytes_to_write // num_files
    
    print(f"Generating {num_files} files in '{output_dir}', total size: {size_mb:.2f} MB (~{bytes_per_file / 1024:.1f} KB per file)...")
    
    for i in range(num_files):
        file_path = os.path.join(output_dir, f"input_{i}.txt")
        written = 0
        with open(file_path, "w", encoding="utf-8") as f:
            while written < bytes_per_file:
                paragraph = generate_paragraph(random.randint(40, 80)) + "\n"
                f.write(paragraph)
                written += len(paragraph.encode("utf-8"))
                
    print("Data generation complete!")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate text files for MapReduce testing.")
    parser.add_argument("--dir", type=str, default="input_data", help="Output directory for text files")
    parser.add_argument("--files", type=int, default=10, help="Number of files to generate")
    parser.add_argument("--size-mb", type=float, default=10.0, help="Total size of generated dataset in MB")
    
    args = parser.parse_args()
    generate_data(args.dir, args.files, args.size_mb)

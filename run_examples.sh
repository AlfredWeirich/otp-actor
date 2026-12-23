for file in examples/*.rs; do
echo "Running example $(basename "$file" .rs)"
 cargo run --example "$(basename "$file" .rs)"
done
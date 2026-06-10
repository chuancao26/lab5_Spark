cat << 'EOF' > extraer.py
import zipfile, os
limite = 5 * 1024**3
actual = 0
os.makedirs('/mnt/gutenberg_txt', exist_ok=True)

with zipfile.ZipFile('/mnt/gutenberg.zip', 'r') as z:
    for f in z.infolist():
        if f.filename.endswith('.txt'):
            if actual + f.file_size > limite: 
                break
            z.extract(f, '/mnt/gutenberg_txt/')
            actual += f.file_size

print("Extraccion de 5 GB completada.")
EOF

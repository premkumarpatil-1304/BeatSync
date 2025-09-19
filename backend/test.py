# test_import.py
try:
    import aiofiles
    print("aiofiles imported successfully")
    print(f"Version: {aiofiles.__version__}")
except ImportError as e:
    print(f"Import error: {e}")

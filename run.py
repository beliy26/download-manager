"""Запуск менеджера загрузок: python run.py [--port 8090] [--dir downloads]"""
import argparse
import os

import uvicorn


def main() -> None:
    parser = argparse.ArgumentParser(description='Download manager with web UI')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8090)
    parser.add_argument('--dir', default=None,
                        help='папка для загрузки файлов (по умолчанию ./downloads)')
    args = parser.parse_args()

    if args.dir:
        os.environ['DM_DOWNLOAD_DIR'] = args.dir

    uvicorn.run('dm.app:app', host=args.host, port=args.port, log_level='warning')


if __name__ == '__main__':
    main()

import subprocess
import os
import re

REPO_PATH = r'd:\Git-repos\BSS\OmniStateStore'

def find_include_block(lines):
    include_indices = [i for i, line in enumerate(lines) if re.match(r'\s*#include', line)]
    if not include_indices:
        return None, None

    start = include_indices[0]
    end = include_indices[-1]

    while start > 0 and (lines[start - 1].strip() == '' or lines[start - 1].strip().startswith('//')):
        start -= 1

    while end < len(lines) - 1 and lines[end + 1].strip() == '':
        end += 1

    return start, end


def run_git(args):
    result = subprocess.run(
        args,
        capture_output=True, cwd=REPO_PATH
    )
    return result


def main():
    result = run_git(['git', 'diff', '8b4ebb5a^..8b4ebb5a', '--name-only', '--', '*.h', '*.cpp'])
    files = [f.strip() for f in result.stdout.decode('utf-8').strip().split('\n') if f.strip()]

    changed_count = 0
    skipped_count = 0
    error_count = 0

    for filepath in files:
        result = run_git(['git', 'show', f'8b4ebb5a^:{filepath}'])
        if result.returncode != 0:
            skipped_count += 1
            continue
        old_content = result.stdout.decode('utf-8')
        old_lines = old_content.splitlines(keepends=False)

        full_path = os.path.join(REPO_PATH, filepath)
        if not os.path.exists(full_path):
            skipped_count += 1
            continue

        with open(full_path, 'r', encoding='utf-8', newline='') as f:
            new_content = f.read()

        new_lines = new_content.splitlines(keepends=False)

        old_start, old_end = find_include_block(old_lines)
        new_start, new_end = find_include_block(new_lines)

        if old_start is None and new_start is None:
            skipped_count += 1
            continue

        old_include_text = '\n'.join(old_lines[old_start:old_end + 1])
        new_include_text = '\n'.join(new_lines[new_start:new_end + 1])

        if old_include_text == new_include_text:
            skipped_count += 1
            continue

        result_lines = (
            new_lines[:new_start] +
            old_lines[old_start:old_end + 1] +
            new_lines[new_end + 1:]
        )

        with open(full_path, 'rb') as f:
            raw = f.read(4096)
            if b'\r\n' in raw:
                line_ending = '\r\n'
            else:
                line_ending = '\n'

        result_content = line_ending.join(result_lines)
        if new_content.endswith('\n') or new_content.endswith('\r\n'):
            result_content += line_ending

        with open(full_path, 'w', encoding='utf-8', newline='') as f:
            f.write(result_content)

        changed_count += 1
        print(f'Fixed includes: {filepath}')

    print(f'\nDone. {changed_count} files changed, {skipped_count} files skipped, {error_count} errors.')


if __name__ == '__main__':
    main()
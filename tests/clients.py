#!/usr/bin/env python3
"""Opt-in coding client checks against a deterministic upstream fixture.

No SubQ credentials, production config, or production conversations are used.
Usage: python3 tests/clients.py /path/to/subq-proxy [--pi-opencode]
"""
import http.server
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import urllib.request


requests = []
decision_calls = []


class Upstream(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if self.path == '/v1/systemone':
            assert request['model'] == 'subq-snap-1.3'
            decision_calls.append(request)
            result = {'model': 'subq-snap-1.3', 'answers': {'category': {'type': 'choice', 'choice': 'compiler_error', 'confidence': 1, 'probabilities': {'compiler_error': 1, 'success': 0}}}, 'usage': {'input_tokens': 50, 'output_tokens': 0}}
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps(result).encode())
            return
        requests.append(request)
        assert self.path == '/v1/chat/completions'
        assert request['stream'] is True
        assert request['model'] == 'subq-savant-1.5'
        assert request.get('reasoning_effort', 'high') in ('low', 'high', 'max')
        assert request.get('temperature', 1) == 1
        messages = request['messages']
        if not request.get('tools') and not any(m['role'] == 'tool' for m in messages):
            # OpenCode also generates a title and summary without tools.
            delta = {'content': 'Read probe file'}
            finish = 'stop'
        elif any(m['role'] == 'tool' for m in messages):
            decision = any('compiler_error' in str(m.get('content','')) for m in messages if m['role']=='tool')
            assert decision or any('SUBQ_CLIENT_TOOL_OK' in str(m.get('content', '')) for m in messages if m['role'] == 'tool'), 'Client tool execution failed'
            delta = {'content': 'SUBQ_DECISION_TOOL_OK' if decision else 'SUBQ_CLIENT_TOOL_OK'}
            finish = 'stop'
        else:
            functions = [t['function'] for t in request.get('tools', [])]
            names = [f['name'] for f in functions]
            name = next((n for n in names if any(n == leaf or n.endswith('_' + leaf) for leaf in ['exec_command', 'shell_command', 'shell', 'bash'])), None)
            decision_name = next((n for n in names if 'subq_decide' in n),None)
            if decision_name:
                name = decision_name
            assert name, f'No shell function among {names}'
            args = {'cmd': 'cat probe.txt', 'max_output_tokens': 256} if name.endswith('exec_command') else {'command': 'cat probe.txt'}
            if decision_name:
                args = {'state': 'Rust build failed', 'questions': {'category': {'type': 'choice','instructions': 'Classify the build','criteria': {'compiler_error':'Compilation failed','success':'Build passed'}}}}
            delta = {'tool_calls': [{'index': 0, 'id': 'fixture_read', 'type': 'function', 'function': {'name': name, 'arguments': json.dumps(args)}}]}
            finish = 'tool_calls'
        chunks = [
            {'id': 'chatcmpl-fixture', 'object': 'chat.completion.chunk', 'created': int(time.time()), 'model': 'subq-savant-1.5', 'choices': [{'index': 0, 'delta': delta, 'finish_reason': finish}]},
            {'id': 'chatcmpl-fixture', 'choices': [], 'usage': {'prompt_tokens': 20, 'completion_tokens': 10, 'total_tokens': 30}},
        ]
        wire = ''.join('data: ' + json.dumps(c) + '\n\n' for c in chunks) + 'data: [DONE]\n\n'
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.end_headers()
        self.wfile.write(wire.encode())


def check_pi_opencode(work, env, port, model):
    url = f'http://127.0.0.1:{port}/v1'
    key = env['SUBQ_GATEWAY_API_KEY']
    agent = work / '.pi/agent'
    agent.mkdir(parents=True)
    (agent / 'models.json').write_text(json.dumps({'providers': {'subq': {
        'api': 'openai-completions', 'baseUrl': url, 'apiKey': key,
        'models': [{'id': model, 'name': 'Savant', 'contextWindow': 4000000, 'maxTokens': 131072}],
    }}}))
    opencode = work / '.config/opencode'
    opencode.mkdir(parents=True)
    target = f'fixture/{model}'
    (opencode / 'opencode.json').write_text(json.dumps({
        'model': target, 'small_model': target, 'enabled_providers': ['fixture'],
        'autoupdate': False, 'provider': {'fixture': {
            'npm': '@ai-sdk/openai-compatible', 'name': 'Fixture',
            'options': {'baseURL': url, 'apiKey': key},
            'models': {model: {'name': 'Savant', 'limit': {'context': 4000000, 'output': 131072}}},
        }},
    }))
    env = dict(env, OPENCODE_DISABLE_MODELS_FETCH='1', OPENCODE_DISABLE_PROJECT_CONFIG='1',
               OPENCODE_DISABLE_DEFAULT_PLUGINS='1', OPENCODE_DISABLE_SHARE='1')
    for command in [
        ['pi', '--offline', '--no-extensions', '--no-skills', '--no-mcp', '--no-session',
         '--no-context-files', '--tools', 'bash', '--model', f'subq/{model}', '-p'],
        ['opencode', 'run', '--model', target, '--format', 'json'],
    ]:
        before = len(requests)
        result = subprocess.run(
            [*command, 'Read probe.txt with a shell tool and reply with its contents.'],
            cwd=work, env=env, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=90,
        )
        assert result.returncode == 0, result.stderr + result.stdout
        assert 'SUBQ_CLIENT_TOOL_OK' in result.stdout, result.stdout
        assert any(m['role'] == 'tool' and 'SUBQ_CLIENT_TOOL_OK' in str(m.get('content'))
                   for request in requests[before:] for m in request['messages']), result.stdout
        print(json.dumps({'client': command[0], 'status': 'passed', 'tool_round_trip': True}))


def main():
    profiles = Path(__file__).resolve().parents[1] / 'codex'
    profile = tomllib.loads((profiles / 'subq-savant.config.toml').read_text())
    catalog = json.loads((profiles / 'subq-savant.json').read_text())
    assert profile['model'] == 'subq-savant-1.5'
    assert {m['slug'] for m in catalog['models']} == {profile['model']}
    with tempfile.TemporaryDirectory(prefix='subq-client-') as directory:
        work = Path(directory)
        (work / 'probe.txt').write_text('SUBQ_CLIENT_TOOL_OK\n')
        upstream = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Upstream)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        with socket.socket() as reserve:
            reserve.bind(('127.0.0.1', 0))
            port = reserve.getsockname()[1]
        env = {'PATH': os.environ['PATH'], 'HOME': str(work)}
        env.update(SUBQ_LISTEN=f'127.0.0.1:{port}', SUBQ_BASE_URL=f'http://127.0.0.1:{upstream.server_port}/v1', SUBQ_GATEWAY_API_KEY='fixture-not-a-real-key')
        with subprocess.Popen([str(Path(sys.argv[1]).resolve())], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) as proxy:
            try:
                for _ in range(100):
                    try:
                        urllib.request.urlopen(f'http://127.0.0.1:{port}/healthz', timeout=1).close()
                        break
                    except OSError:
                        time.sleep(.05)
                gateway_key = work / 'fixture-key'
                gateway_key.write_text(env['SUBQ_GATEWAY_API_KEY'])
                decide = Path(sys.argv[1]).resolve().with_name('subq-decide')
                question = {'state': 'Build failed', 'questions': {'category': {
                    'instructions': 'Classify', 'type': 'choice',
                    'criteria': {'compiler_error': 'Failed', 'success': 'Succeeded'},
                }}}
                cli = subprocess.run(
                    [str(decide)], input=json.dumps(question), cwd=work, text=True,
                    capture_output=True, timeout=10, check=True,
                    env=dict(env, SUBQ_GATEWAY_URL=f'http://127.0.0.1:{port}',
                             SUBQ_GATEWAY_KEY_FILE=str(gateway_key)),
                )
                assert json.loads(cli.stdout)['answers']['category']['choice'] == 'compiler_error'
                print(json.dumps({'client': 'subq-decide', 'status': 'passed'}))
                config = {
                    'model_provider': 'subq', 'model': profile['model'],
                    'model_catalog_json': str(profiles / 'subq-savant.json'),
                    'model_providers.subq.name': 'SubQ fixture',
                    'model_providers.subq.base_url': f'http://127.0.0.1:{port}/v1',
                    'model_providers.subq.env_key': 'SUBQ_GATEWAY_API_KEY',
                    'model_providers.subq.wire_api': 'responses',
                    'model_providers.subq.supports_websockets': False,
                    'model_providers.subq.request_max_retries': 0,
                    'model_providers.subq.stream_max_retries': 0,
                    'model_reasoning_effort': profile['model_reasoning_effort'], 'web_search': 'disabled',
                }
                command = ['codex', 'exec', '--ignore-user-config', '--skip-git-repo-check', '--ephemeral', '--json', '-s', 'read-only', '-C', str(work)]
                for key, value in config.items():
                    command.extend(['-c', key + '=' + json.dumps(value)])
                command.append('Read probe.txt using a shell tool, then reply with its contents. Do not change any files.')
                result = subprocess.run(command, env=env, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=90)
                assert result.returncode == 0, result.stderr + result.stdout
                assert len(requests) >= 2, result.stdout
                assert 'SUBQ_CLIENT_TOOL_OK' in result.stdout, result.stdout
                print(json.dumps({'client': 'codex', 'status': 'passed', 'requests': len(requests), 'tool_round_trip': True}))
                mcp_command = command[:-1] + ['-c', f'mcp_servers.subq.url="http://127.0.0.1:{port}/mcp"', '-c', 'mcp_servers.subq.bearer_token_env_var="SUBQ_GATEWAY_API_KEY"', '-c', 'features.tool_search=false', 'Use the subq_decide MCP tool to classify a Rust build failure.']
                before = len(decision_calls)
                result = subprocess.run(mcp_command, env=env, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=90)
                assert result.returncode == 0, result.stderr + result.stdout
                assert len(decision_calls) == before + 1, result.stderr + result.stdout
                assert 'SUBQ_DECISION_TOOL_OK' in result.stdout, result.stdout
                print(json.dumps({'client': 'codex', 'mcp_decision_tool': 'passed'}))
                if '--pi-opencode' in sys.argv[2:]:
                    check_pi_opencode(work, env, port, profile['model'])
            finally:
                proxy.terminate()
                proxy.wait(timeout=5)
                upstream.shutdown()


if __name__ == '__main__':
    main()

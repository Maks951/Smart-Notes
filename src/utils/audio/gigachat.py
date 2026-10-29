from promt import content
from mylib import *
import uuid
import json


with open('src/secret.json', 'r', encoding='utf-8') as file:
    data = json.load(file)
auth = data['auth']

response = get_token(auth)
if response != -1:
    giga_token = response.json()['access_token']


conversation_history = [{
    'role': 'system',
    'content': content
}]
response = None


def primary_replic_process(message):
    if len(conversation_history) == 10:
        conversation_history.pop(1)
    response, conversation_history = get_chat_completion(giga_token, message, conversation_history)
    return json.loads(response.json()['choices'][0]['message']['content'])


def parse_normalise_response(answer):
    try:
        data = json.loads(answer)
        if type(data['num_normalised']) != int:
            return 0
        return 1
            
    except:
        return 0


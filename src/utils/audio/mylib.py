import requests
import uuid
import json


def get_token(auth_token, scope='GIGACHAT_API_PERS'):
    ru_uid = str(uuid.uuid4())
    url = 'https://ngw.devices.sberbank.ru:9443/api/v2/oauth'
    headers = {
        'Content-Type': 'application/x-www-form-urlencoded',
        'Accept': 'application/json',
        'RqUID': ru_uid,
        'Authorization': f'Basic {auth_token}'
    }
    payload = {
        'scope': scope
    }
    try:
        response = requests.post(url, headers=headers, data=payload, verify=False)
        return response
    except requests.RequestException as e:
        print(f'Ошибка: {str(e)}')
        return -1


def get_chat_completion(auth_token, user_message, conversation_history=None):
    url = 'https://gigachat.devices.sberbank.ru/api/v1/chat/completions'
    
    if conversation_history is None:
        conversation_history = []
    conversation_history.append({
        'role': 'user',
        'content': user_message
    })
    
    payload = json.dumps(
        {
            'model': 'GigaChat',
            'messages': conversation_history,
            'temperature': 1,
            'top_p': 0.1,
            'n': 1,
            'stream': False,
            'max_tokens': 512,
            'repetition_penalty': 1,
            'update_interval': 0
        }
    )
    
    headers = {
        'Content-Type': 'application/json',
        'Accept': 'application/json',
        'Authorization': f'Bearer {auth_token}'
    }
    
    try:
        response = requests.request('POST', url, headers=headers, data=payload, verify=False)
        
        response_data = response.json()
        print(response_data)
        
        conversation_history.append({
            'role': 'assistant',
            'content': response_data['choices'][0]['message']['content']
        })
        
        return response, conversation_history
    except requests.RequestException as e:
        print(f'Произошла ошибка: {str(e)}')
        return None, conversation_history

    
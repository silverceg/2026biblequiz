# 말씀 보석 퀴즈 (서버 버전)

이름 + 숫자 4자리로 접속하면 어느 핸드폰에서든 기록이 이어지고, 대결 순위표가 보이는 버전입니다.

## 폴더 구성
- server.js : 게임을 보여 주고 기록·순위표를 저장하는 서버
- package.json, render.yaml : Render 설정
- public/ : 게임 화면 파일 (index.html, sw.js, manifest.json, 아이콘)

## 1. 기록 저장소 만들기 (Neon, 무료)
1. neon.tech 가입 → New Project → 이름 gem-quiz, 지역은 Asia Pacific (Singapore)
2. 만들어지면 나오는 Connection string(postgresql://로 시작)을 복사해 둡니다.

## 2. GitHub에 올리기
새 저장소(예: gem-quiz-server)를 만들고 이 폴더 안의 파일과 public 폴더를 통째로 끌어다 올립니다.

## 3. Render에서 Web Service 만들기
1. Render → New + → Web Service → 방금 만든 저장소 선택
2. Runtime: Node / Build Command: npm install / Start Command: node server.js / Instance Type: Free
3. Environment Variables에 추가
   - DATABASE_URL = 1번에서 복사한 Neon 주소
   - PIN_SALT = 아무 영어·숫자 20자 (한 번 정하면 바꾸지 마세요. 바꾸면 모두 비밀번호가 안 맞습니다)
4. Create Web Service → 몇 분 뒤 https://○○○.onrender.com 주소로 접속

## 알아 둘 점
- 무료 서버는 15분 동안 아무도 안 쓰면 잠들어서, 다음 첫 접속에 1분쯤 걸립니다.
- 숫자 비밀번호 없이 이름만 쓰려면 Environment Variables에 REQUIRE_PIN = 0 을 추가합니다.
- 아이가 숫자를 잊어버리면 Neon의 SQL Editor에서 `delete from players where name='이름';` 으로 지우고 다시 만들면 됩니다(기록도 지워짐).

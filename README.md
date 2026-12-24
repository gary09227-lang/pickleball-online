# 匹克球連線對打

瀏覽器裡的雙人匹克球單打遊戲。打開網址就能連線對打，不用安裝、不用登入，也不需要自己的伺服器。

**遊戲網址：<https://gary09227-lang.github.io/pickleball-online/>**（需先開啟 GitHub Pages：Settings → Pages → Branch 選 `main`）

## 怎麼玩

| 動作 | 電腦 | 手機 |
| --- | --- | --- |
| 移動 | 方向鍵或 WASD | 左下搖桿 |
| 抽球 | J 或空白鍵 | 抽球按鈕 |
| 放小球 | K | 小球按鈕 |
| 高吊 | L | 高吊按鈕 |
| 發球 | 按住擊球鍵，在綠色區放開 | 同左 |

採單打發球得分制，有廚房區與兩次落地規則，可選 5、7 或 11 分獲勝，須領先 2 分。

## 連線對打

1. 一人按「開房間」，把邀請連結或 4 位數房號傳給朋友。
2. 朋友打開連結，按「加入」。
3. 等待時，房主請讓遊戲畫面開著。

兩個瀏覽器以 WebRTC 直接傳資料。配對使用免費的公用服務 [PeerJS Cloud](https://peerjs.com/)，所以它停擺時無法開房間。有些公司網路或行動網路會擋直接連線，這時請其中一方換成 Wi-Fi 試試。

## 檔案

- `index.html`：遊戲本體
- `p2p.js`：連線層。可用 `window.P2P_OPTIONS` 換成自己的 PeerServer，同時要修改 `index.html` 內的 Content-Security-Policy。
- `peerjs.min.js`：PeerJS 1.5.5，MIT 授權（`peerjs.LICENSE.txt`），只移除了 source map 註解

`index.html` 也可以單獨發布成 Claude Artifact，那時會改用 Artifact 的 `room` 功能連線。

## 隱私與安全

- 程式碼不含金鑰或帳號資料，沒有追蹤或分析工具。
- 名字和設定只存在自己的瀏覽器，連線時名字會傳給對手。
- 直接連線時，對手的裝置與配對服務可以得知你的 IP；字型從 Google Fonts 載入，Google 也會看到 IP。房號只有 4 位數，請只和認識的人玩。
- 對手傳來的資料會先檢查格式與範圍，名字只當作純文字顯示。
- 比賽結果由玩家的裝置判定，沒有防作弊，適合朋友間娛樂。

set $tier hot;
error_page 502 504 = @recover;
proxy_pass http://results;

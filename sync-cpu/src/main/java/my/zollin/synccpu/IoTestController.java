package my.zollin.synccpu;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
public class IoTestController {

    @GetMapping("/io-test")
    public void ioTest() throws InterruptedException {
        Thread.sleep(500);
    }
}

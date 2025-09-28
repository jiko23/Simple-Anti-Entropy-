#from datetime import datetime
class Node:
    def __init__(self, message: tuple):
        self.msg = message
        self.next = None

class MessageQueue:
    def __init__(self) -> None:
        self.firstMsg = None
        self.lastMsg = None
        self.totalMsg = 0
    
    def isMsgQueueEmpty(self):
        if(self.totalMsg == 0):
            return True
        return False
    
    def sortMsgByTimestamp(self):
        return
    
    def insertMsgIntoQueue(self, message: tuple):
        node = Node(message)

        if(self.isMsgQueueEmpty() == True):
            self.firstMsg = node
            self.lastMsg = node
            self.totalMsg += 1
            return
        else:
            self.lastMsg.next = node
            self.lastMsg = node
            self.totalMsg += 1
        return
    
    def deleteMsgFromQueue(self):
        if(self.totalMsg == 0):
            return "Message Queue is empty..."
        else:
            tmp = self.firstMsg
            self.firstMsg = tmp.next
            self.totalMsg -= 1
        return tmp.msg

    def deleteMessageFromAnyplace(self, node):
        if(self.totalMsg == 0):
            return "Empty message queue!!!"
        else:
            temp = self.firstMsg
            while temp:
                if(temp.next == node):
                    temp.next = node.next
                    self.totalMsg -= 1
                temp = temp.next
        return
    
    def traverseQueue(self):
        tmp = self.firstMsg
        while tmp:
            print(tmp.msg)
            tmp = tmp.next

"""
if __name__ == '__main__':
    msgQueue = MessageQueue()

    #first and last message
    print("first msg: {}".format(msgQueue.firstMsg))
    print("last msg: {}".format(msgQueue.lastMsg))
    print("total messages in queue: {}".format(msgQueue.totalMsg))

    #insert message
    msgQueue.insertMsgIntoQueue(('S1', datetime.now(), "This is jayanta"))
    msgQueue.insertMsgIntoQueue(('S2', datetime.now(), "This is anish"))
    print("first msg: {}".format(msgQueue.firstMsg.msg))
    print("last msg: {}".format(msgQueue.lastMsg.msg))
    print("total messages in queue: {}".format(msgQueue.totalMsg))

    #display queue
    msgQueue.traverseQueue()

    #delete a message
    msgQueue.deleteMsgFromQueue()
    print("first msg: {}".format(msgQueue.firstMsg.msg))
    print("last msg: {}".format(msgQueue.lastMsg.msg))
    print("total messages in queue: {}".format(msgQueue.totalMsg))

    #display queue
    msgQueue.traverseQueue()
"""